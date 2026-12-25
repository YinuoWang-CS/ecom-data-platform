"""用代码生成 Tableau 工作簿（.twbx），不用手动拖拽，也方便用 Git 管理版本。

    python tableau/build_workbook.py          （先运行 python -m pipeline.export）

.twb 本质上是一个 XML 文件，.twbx 是把它和数据一起压缩成的 zip。
生成的文件用 Tableau 官方公开的结构定义（XSD）检查过：github.com/tableau/tableau-document-schemas
"""
import tempfile
import uuid
import zipfile
from pathlib import Path
from xml.sax.saxutils import escape, quoteattr

from tableauhyperapi import Connection, CreateMode, HyperProcess, SqlType, TableDefinition, TableName, Telemetry

HERE = Path(__file__).resolve().parent
CSV, TWBX = HERE / "data" / "orders.csv", HERE / "olist_delivery.twbx"
DS = "federated.olistorders"                    # 数据源的内部名字
CONN = "textscan.olistorders"

# 数据表的列：名字 -> (类型, 显示名, 角色)
COLUMNS = {
    "order_id": ("string", "订单号", "dimension"), "purchase_date": ("date", "下单日期", "dimension"),
    "state": ("string", "州", "dimension"), "state_name": ("string", "州名", "dimension"),
    "lat": ("real", "纬度", "measure"), "lng": ("real", "经度", "measure"),
    "category": ("string", "品类", "dimension"), "goods_value": ("real", "商品金额", "measure"),
    "freight_value": ("real", "运费", "measure"), "delivery_days": ("real", "送达天数", "measure"),
    "days_vs_promise": ("integer", "比承诺晚几天", "measure"), "is_late": ("integer", "是否晚到", "measure"),
    "seller_shipped_late": ("integer", "卖家发货晚", "measure"), "distance_km": ("real", "距离（公里）", "measure"),
    "review_score": ("integer", "评分", "measure"), "is_bad_review": ("integer", "是否差评", "measure"),
}
GEO = {"lat": "[Geographical].[Latitude]", "lng": "[Geographical].[Longitude]"}

# 计算字段：内部名 -> (显示名, 类型, 角色, 公式, 默认数字格式)
CALCS = {
    "calc_orders": ("订单数 Orders", "integer", "measure", "COUNT([order_id])", "n#,##0"),
    "calc_late": ("晚到率 Late rate", "real", "measure", "AVG([is_late])", "p0.0%"),
    "calc_bad": ("差评率 Bad reviews", "real", "measure", "AVG([is_bad_review])", "p0.0%"),
    "calc_score": ("平均评分 Avg rating", "real", "measure", "AVG([review_score])", "n0.00"),
    "calc_bucket": ("比承诺 vs promise", "string", "dimension",
                    "IF [days_vs_promise] <= -11 THEN '1 早 11+ 天 early' "
                    "ELSEIF [days_vs_promise] <= -6 THEN '2 早 6–10 天 early' "
                    "ELSEIF [days_vs_promise] <= 0 THEN '3 早 0–5 天 early' "
                    "ELSEIF [days_vs_promise] <= 3 THEN '4 晚 1–3 天 late' "
                    "ELSEIF [days_vs_promise] <= 7 THEN '5 晚 4–7 天 late' "
                    "ELSE '6 晚 8+ 天 late' END", None),
    "calc_group": ("是否晚到（文字）", "string", "dimension", "IF [is_late] = 1 THEN '晚到' ELSE '准时' END", None),
    "calc_category": ("商品品类", "string", "dimension", "REPLACE([category], '_', ' ')", None),
    "calc_seller": ("卖家 Seller", "string", "dimension",
                    "IF [seller_shipped_late] = 1 THEN '发货晚 Late' ELSE '准时发货 On time' END", None),
}
BLUE, ORANGE, INK, MUTED = "#257de0", "#f47230", "#191919", "#666666"


def column_xml(name: str) -> str:
    """一个字段的定义。"""
    if name in CALCS:
        caption, dtype, role, formula, fmt = CALCS[name]
        fmt_xml = f" default-format={quoteattr(fmt)}" if fmt else ""
        kind = "quantitative" if role == "measure" else "nominal"
        return (f"<column caption={quoteattr(caption)} datatype='{dtype}'{fmt_xml} name='[{name}]' role='{role}' "
                f"type='{kind}'><calculation class='tableau' formula={quoteattr(formula)} /></column>")
    dtype, caption, role = COLUMNS[name]
    kind = "quantitative" if role == "measure" else ("ordinal" if dtype == "date" else "nominal")
    geo = f" semantic-role='{GEO[name]}'" if name in GEO else ""
    return f"<column caption={quoteattr(caption)} datatype='{dtype}' name='[{name}]' role='{role}'{geo} type='{kind}' />"


# 字段在图里的用法：前缀 -> (聚合方式, 后缀, 类型)
USES = {"none": ("None", "nk", "nominal"), "usr": ("User", "qk", "quantitative"),
        "avg": ("Avg", "qk", "quantitative"), "tmn": ("Month-Trunc", "qk", "quantitative")}


def pill(use: str, name: str) -> str:
    """Tableau 架子上的「药丸」，例如 [数据源].[usr:calc_late:qk]。"""
    return f"[{DS}].[{use}:{name}:{USES[use][1]}]"


def bilingual(title: str, size: int = 11) -> str:
    """标题写成「中文|English」，中文在上面一行，英文在下面一行。"""
    zh, _, en = title.partition("|")
    second = f"<run>Æ&#10;</run><run fontcolor='{MUTED}' fontsize='{size - 2}'>{escape(en)}</run>" if en else ""
    return f"<formatted-text><run bold='true' fontcolor='{INK}' fontsize='{size}'>{escape(zh)}</run>{second}</formatted-text>"


def worksheet(name: str, title: str, fields: list[tuple[str, str]], rows: str, cols: str, mark: str,
              encodings: str = "", style: str = "", extra_view: str = "", label: str = "") -> str:
    """一张工作表。fields 是用到的 [(用法, 字段)]。"""
    columns = "".join(column_xml(f) for f in sorted({f for _, f in fields}))
    # 计算字段引用到的原始列，也要声明
    needed = {c for _, f in fields if f in CALCS for c in COLUMNS if f"[{c}]" in CALCS[f][3]}
    columns += "".join(column_xml(c) for c in sorted(needed - {f for _, f in fields}))
    instances = "".join(
        f"<column-instance column='[{f}]' derivation='{USES[u][0]}' name='[{u}:{f}:{USES[u][1]}]' pivot='key' "
        f"type='{USES[u][2]}' />" for u, f in sorted(set(fields)))
    maps = "<mapsources><mapsource name='Tableau' /></mapsources>" if name == "地图" else ""
    return f"""
    <worksheet name={quoteattr(name)}>
      <layout-options><title>{bilingual(title)}</title></layout-options>
      <table>
        <view>
          <datasources><datasource caption='orders' name='{DS}' /></datasources>
          {maps}
          <datasource-dependencies datasource='{DS}'>{columns}{instances}</datasource-dependencies>
          {extra_view}
          <aggregation value='true' />
        </view>
        <style>{style}</style>
        <panes>
          <pane selection-relaxation-option='selection-relaxation-allow'>
            <view><breakdown value='auto' /></view>
            <mark class='{mark}' />
            <encodings>{encodings}</encodings>
            {label}
          </pane>
        </panes>
        <rows>{rows}</rows>
        <cols>{cols}</cols>
      </table>
      <simple-id uuid='{{{str(uuid.uuid5(uuid.NAMESPACE_URL, name)).upper()}}}' />
    </worksheet>"""


def mark_style(color: str | None = None, labels: bool = True, size: float | None = None) -> str:
    parts = []
    if labels:                                          # cull：标签太挤时自动隐藏一部分
        parts.append("<format attr='mark-labels-show' value='true' /><format attr='mark-labels-cull' value='true' />")
    if color:
        parts.append(f"<format attr='mark-color' value='{color}' />")
    if size:
        parts.append(f"<format attr='size' value='{size}' />")
    return f"<style><style-rule element='mark'>{''.join(parts)}</style-rule></style>"


def tooltip(title: tuple[str, str], fields: list[str]) -> str:
    """鼠标停在图上时的提示：第一行是名字，下面每行一个数字。不写的话，Tableau 会把经纬度也显示出来。"""
    lines = "".join(f"<run>Æ&#10;</run><run fontcolor='{MUTED}'>{escape(CALCS[f][0])}：</run>"
                    f"<run bold='true' fontcolor='{INK}'>&lt;{pill('usr', f)}&gt;</run>" for f in fields)
    return (f"<customized-tooltip><formatted-text><run bold='true' fontcolor='{INK}' fontsize='12'>&lt;{pill(*title)}&gt;</run>"
            f"{lines}</formatted-text></customized-tooltip>")


def kpi(name: str, field: str) -> str:
    """数字卡片：上面一行小字是名字，下面一行大字是数字。"""
    caption = CALCS[field][0]
    label = f"""<customized-label><formatted-text>
        <run fontcolor='{MUTED}' fontsize='11'>{caption}</run><run>Æ&#10;</run>
        <run bold='true' fontcolor='{INK}' fontsize='24'>&lt;{pill('usr', field)}&gt;</run>
      </formatted-text></customized-label>{mark_style(labels=True)}"""
    return worksheet(name, " ", [("usr", field)], "", "", "Text", f"<text column='{pill('usr', field)}' />", label=label,
                     style="<style-rule element='cell'><format attr='text-align' value='center' /></style-rule>")


def map_range(cols: tuple[int, int], rows: tuple[int, int]) -> str:
    """固定地图显示的范围，让它一直对准巴西。不固定的话，发布到网页以后会缩小成整个世界。

    单位是米（网页地图常用的坐标 EPSG:3857）：往东、往北是正数。
    """
    axis = "".join(f"<encoding attr='space' class='0' field='{pill('avg', field)}' field-type='quantitative' "
                   f"max='{high}.0' min='{low}.0' projection='EPSG:3857' range-type='fixed' scope='{shelf}' type='space' />"
                   for field, shelf, (low, high) in (("lng", "cols", cols), ("lat", "rows", rows)))
    return f"<style-rule element='axis'>{axis}</style-rule>"


def palette(field: str, mapping: dict[str, str]) -> str:
    """给分类指定颜色，保证每次打开颜色都一样。分类的颜色要写在数据源里，写在工作表里不会生效。"""
    maps = "".join(f"<map to='{c}'><bucket>&quot;{k}&quot;</bucket></map>" for k, c in mapping.items())
    return ("<style><style-rule element='mark'>"
            f"<encoding attr='color' field='[none:{field}:nk]' type='palette'>{maps}</encoding></style-rule></style>")


def sheets() -> dict[str, str]:
    late, score, orders, bad = (pill("usr", f) for f in ("calc_late", "calc_score", "calc_orders", "calc_bad"))
    return {
        "KPI 订单数": kpi("KPI 订单数", "calc_orders"), "KPI 晚到率": kpi("KPI 晚到率", "calc_late"),
        "KPI 平均评分": kpi("KPI 平均评分", "calc_score"), "KPI 差评率": kpi("KPI 差评率", "calc_bad"),
        "地图": worksheet(
            "地图", "哪些州最容易晚到？点一个州，其他图会跟着变|Bigger = more orders, darker = more late. Click a state to filter.",
            [("avg", "lat"), ("avg", "lng"), ("none", "state_name"), ("usr", "calc_late"), ("usr", "calc_orders"),
             ("usr", "calc_score")],
            pill("avg", "lat"), pill("avg", "lng"), "Circle",
            f"<size column='{orders}' /><color column='{late}' /><lod column='{pill('none', 'state_name')}' />"
            f"<tooltip column='{score}' />",
            style=map_range(cols=(-10_000_000, -1_400_000), rows=(-3_950_000, 750_000))
            + f"<style-rule element='mark'><encoding attr='color' field='{late}' palette='orange_10_0' type='interpolated' /></style-rule>",
            label=tooltip(("none", "state_name"), ["calc_late", "calc_orders", "calc_score"]) + mark_style(labels=False)),
        "每月晚到率": worksheet(
            "每月晚到率", "晚到集中在 2017 年 11 月和 2018 年 2–3 月|Late share peaked in Nov 2017 and Feb–Mar 2018", [("tmn", "purchase_date"), ("usr", "calc_late")],
            late, pill("tmn", "purchase_date"), "Line", label=mark_style(BLUE, labels=False)),
        "晚到和评分": worksheet(
            "晚到和评分", "晚到超过 3 天，评分掉到 2 分左右|4+ days late: ratings fall to about 2 stars",
            [("none", "calc_bucket"), ("none", "calc_group"), ("usr", "calc_score")],
            pill("none", "calc_bucket"), score, "Bar",
            f"<color column='{pill('none', 'calc_group')}' /><text column='{score}' />",
            label=mark_style()),
        "责任": worksheet(
            "责任", "卖家发货晚时，晚到率更高|Late rate by seller shipping", [("none", "calc_seller"), ("usr", "calc_late")],
            pill("none", "calc_seller"), late, "Bar",
            f"<text column='{late}' />", label=mark_style(BLUE)),
        "品类": worksheet(
            "品类", "订单最多的 8 个品类：差评率|Bad-review rate, 8 largest categories", [("none", "calc_category"), ("usr", "calc_bad"), ("usr", "calc_orders")],
            pill("none", "calc_category"), bad, "Bar", f"<text column='{bad}' />",
            extra_view=f"""<filter class='categorical' column='{pill('none', 'calc_category')}'>
              <groupfilter count='8' end='top' function='end' units='records' xmlns:user='http://www.tableausoftware.com/xml/user' user:ui-marker='end' user:ui-top-by-field='true'>
                <groupfilter direction='DESC' expression='COUNT([order_id])' function='order' user:ui-marker='order'>
                  <groupfilter function='level-members' level='[none:calc_category:nk]' user:ui-enumeration='all' user:ui-marker='enumerate' />
                </groupfilter></groupfilter></filter>
              <shelf-sorts><shelf-sort-v2 dimension-to-sort='{pill('none', 'calc_category')}' direction='DESC' is-on-innermost-dimension='true' measure-to-sort-by='{bad}' shelf='rows' /></shelf-sorts>
              <slices><column>{pill('none', 'calc_category')}</column></slices>""",
            label=mark_style(BLUE)),
    }


def zone(zid: int, name: str, x: int, y: int, w: int, h: int) -> str:
    """仪表板上的一块。坐标的单位是 1/100000。"""
    title = " show-title='false'" if name.startswith("KPI") else ""
    return (f"<zone h='{h}' id='{zid}' name={quoteattr(name)}{title} w='{w}' x='{x}' y='{y}'>"
            "<zone-style><format attr='border-style' value='none' /><format attr='margin' value='6' /></zone-style></zone>")


def dashboard(names: list[str]) -> str:
    layout = {  # 名字: (x, y, 宽, 高)
        "KPI 订单数": (1000, 9000, 24500, 10000), "KPI 晚到率": (25500, 9000, 24500, 10000),
        "KPI 平均评分": (50000, 9000, 24500, 10000), "KPI 差评率": (74500, 9000, 24500, 10000),
        "地图": (1000, 19000, 49000, 43000), "晚到和评分": (50000, 19000, 49000, 43000),
        "每月晚到率": (1000, 62000, 40000, 34000), "责任": (41000, 62000, 25000, 34000),
        "品类": (66000, 62000, 33000, 34000),
    }
    body = "".join(zone(i + 10, n, *layout[n]) for i, n in enumerate(names))
    head = ("巴西电商物流分析：6.8% 的订单晚到，却带来了约三分之一的差评"
            "|Brazilian e-commerce delivery: 6.8% of orders arrive late, yet they bring about a third of all bad reviews")
    note = "数据 Data: Brazilian E-Commerce Public Dataset by Olist (CC BY-NC-SA 4.0)，2016–2018 年，只包括已送达的订单 delivered orders only"
    return f"""
    <dashboard name='物流看板'>
      <style />
      <size maxheight='860' maxwidth='1200' minheight='860' minwidth='1200' sizing-mode='fixed' />
      <zones>
        <zone h='100000' id='1' type-v2='layout-basic' w='100000' x='0' y='0'>
          <zone h='8000' id='2' type-v2='text' w='98000' x='1000' y='1000'>
            {bilingual(head, 15)}
          </zone>
          {body}
          <zone h='3000' id='3' type-v2='text' w='98000' x='1000' y='96500'>
            <formatted-text><run fontcolor='{MUTED}' fontsize='8'>{escape(note)}</run></formatted-text>
          </zone>
        </zone>
      </zones>
      <simple-id uuid='{{{str(uuid.uuid5(uuid.NAMESPACE_URL, 'dashboard')).upper()}}}' />
    </dashboard>"""


def actions() -> str:
    """联动：在地图上点一个州，其他图只显示这个州。"""
    return """
  <actions>
    <action caption='点击州，筛选其他图' name='[Action1_STATE]'>
      <activation auto-clear='true' type='on-select' />
      <source dashboard='物流看板' type='sheet' worksheet='地图' />
      <command command='tsc:tsl-filter'>
        <param name='exclude' value='地图' />
        <param name='special-fields' value='all' />
        <param name='target' value='物流看板' />
      </command>
    </action>
  </actions>"""


def windows(names: list[str]) -> str:
    views = "".join(f"<viewpoint name={quoteattr(n)}><zoom type='entire-view' /></viewpoint>" for n in names)
    out = (f"<window class='dashboard' maximized='true' name='物流看板'><viewpoints>{views}</viewpoints><active id='-1' />"
           f"<simple-id uuid='{{{str(uuid.uuid5(uuid.NAMESPACE_URL, 'win')).upper()}}}' /></window>")
    for n in names:
        out += (f"<window class='worksheet' hidden='true' name={quoteattr(n)}><cards><edge name='left'><strip size='160'>"
                "<card type='pages' /><card type='filters' /><card type='marks' /></strip></edge><edge name='top'>"
                "<strip size='2147483647'><card type='columns' /></strip><strip size='2147483647'><card type='rows' />"
                "</strip><strip size='31'><card type='title' /></strip></edge></cards>"
                f"<simple-id uuid='{{{str(uuid.uuid5(uuid.NAMESPACE_URL, 'win' + n)).upper()}}}' /></window>")
    return out


def make_extract(path: Path) -> int:
    """把 CSV 转成 Tableau 的数据提取文件（.hyper）。Tableau Public 只接受提取文件，不接受直接连 CSV。"""
    types = {"string": SqlType.text(), "date": SqlType.date(), "real": SqlType.double(), "integer": SqlType.big_int()}
    table = TableDefinition(TableName("Extract", "Extract"),
                            [TableDefinition.Column(n, types[t]) for n, (t, _, _) in COLUMNS.items()])
    with HyperProcess(Telemetry.DO_NOT_SEND_USAGE_DATA_TO_TABLEAU,
                      parameters={"default_database_version": "2", "log_config": ""}) as hyper:
        with Connection(hyper.endpoint, str(path), CreateMode.CREATE_AND_REPLACE) as con:
            con.catalog.create_schema("Extract")
            con.catalog.create_table(table)
            return con.execute_command(
                f"COPY {table.table_name} FROM '{CSV}' WITH (format csv, header true, delimiter ',', null '')")


def extract_xml() -> str:
    """告诉 Tableau：数据在压缩包里的 orders.hyper，每一列叫什么、是什么类型。"""
    remote = {"string": (129, "Count"), "date": (133, "Year"), "real": (5, "Sum"), "integer": (20, "Sum")}
    records = "".join(
        f"<metadata-record class='column'><remote-name>{n}</remote-name><remote-type>{remote[t][0]}</remote-type>"
        f"<local-name>[{n}]</local-name><parent-name>[Extract]</parent-name><remote-alias>{n}</remote-alias>"
        f"<ordinal>{i}</ordinal><local-type>{t}</local-type><aggregation>{remote[t][1]}</aggregation>"
        "<contains-null>true</contains-null></metadata-record>" for i, (n, (t, _, _)) in enumerate(COLUMNS.items()))
    return ("<extract count='-1' enabled='true' object-id='' units='records' user-specific='false'><connection access_mode='readonly' author-locale='en_US' "
            "class='hyper' dbname='Data/olist/orders.hyper' default-settings='hyper' schema='Extract' sslmode='' "
            "tablename='Extract' username='tableau_internal_user'><relation name='Extract' table='[Extract].[Extract]' "
            f"type='table' /><metadata-records>{records}</metadata-records></connection></extract>")


def datasource() -> str:
    cols = "".join(f"<column datatype='{t}' name='{n}' ordinal='{i}' />" for i, (n, (t, _, _)) in enumerate(COLUMNS.items()))
    fields = "".join(column_xml(n) for n in (*COLUMNS, *CALCS))
    relation = (f"<relation connection='{CONN}' name='orders.csv' table='[orders#csv]' type='table'>"
                f"<columns character-set='UTF-8' header='yes' locale='en_US' separator=','>{cols}</columns></relation>")
    return f"""
    <datasource caption='orders' inline='true' name='{DS}' version='18.1'>
      <connection class='federated'>
        <named-connections>
          <named-connection caption='orders' name='{CONN}'>
            <connection class='textscan' directory='Data/olist' filename='orders.csv' password='' server='' />
          </named-connection>
        </named-connections>
        {relation}
      </connection>
      <aliases enabled='yes' />
      {fields}
      <column-instance column='[calc_group]' derivation='None' name='[none:calc_group:nk]' pivot='key' type='nominal' />
      {extract_xml()}
      {palette("calc_group", {"准时": BLUE, "晚到": ORANGE})}
      <semantic-values><semantic-value key='[Country].[Name]' value='&quot;Brazil&quot;' /></semantic-values>
    </datasource>"""


# 文件用到的 Tableau 新功能清单。少写一个，Tableau 就会用旧规则检查，然后拒绝打开
FEATURES = ("AccessibleZoneTabOrder", "AnimationOnByDefault", "AutoCreateAndUpdateDSDPhoneLayouts", "IntuitiveSorting",
            "IntuitiveSorting_SP2", "MarkAnimation", "ObjectModelEncapsulateLegacy", "ObjectModelExtractV2",
            "ObjectModelTableType", "SchemaViewerObjectModel", "SetMembershipControl", "SheetIdentifierTracking",
            "VConnDownstreamExtractsWithWarnings", "WindowsPersistSimpleIdentifiers", "ZoneBackgroundTransparency")


def build() -> str:
    s = sheets()
    names = list(s)
    features = "".join(f"<{f} />" for f in FEATURES)
    return f"""<?xml version='1.0' encoding='utf-8' ?>
<workbook original-version='18.1' source-build='0.0.0 (0000.0.0.0)' source-platform='mac' version='18.1' xmlns:user='http://www.tableausoftware.com/xml/user'>
  <document-format-change-manifest>{features}</document-format-change-manifest>
  <preferences><preference name='ui.encoding.shelf.height' value='24' /><preference name='ui.shelf.height' value='26' /></preferences>
  <datasources>{datasource()}</datasources>
  <mapsources><mapsource name='Tableau' /></mapsources>{actions()}
  <worksheets>{''.join(s.values())}</worksheets>
  <dashboards>{dashboard(names)}</dashboards>
  <windows source-height='30'>{windows(names)}</windows>
</workbook>
"""


def main() -> None:
    with tempfile.TemporaryDirectory() as folder, zipfile.ZipFile(TWBX, "w", zipfile.ZIP_DEFLATED) as z:
        extract = Path(folder) / "orders.hyper"
        rows = make_extract(extract)
        z.writestr("olist_delivery.twb", build())
        z.write(extract, "Data/olist/orders.hyper")
    print(f"已生成 {TWBX.name}（{rows:,} 行，{TWBX.stat().st_size / 1e6:.1f} MB）")


if __name__ == "__main__":
    main()
