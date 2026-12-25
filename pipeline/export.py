"""导出给 Tableau 用的两张表。Tableau Public 不能直接连数据库，所以用 CSV。

    python -m pipeline.export
"""
import psycopg

import config

STATE_NAMES = {
    "AC": "Acre", "AL": "Alagoas", "AP": "Amapá", "AM": "Amazonas", "BA": "Bahia", "CE": "Ceará",
    "DF": "Distrito Federal", "ES": "Espírito Santo", "GO": "Goiás", "MA": "Maranhão", "MT": "Mato Grosso",
    "MS": "Mato Grosso do Sul", "MG": "Minas Gerais", "PA": "Pará", "PB": "Paraíba", "PR": "Paraná",
    "PE": "Pernambuco", "PI": "Piauí", "RJ": "Rio de Janeiro", "RN": "Rio Grande do Norte",
    "RS": "Rio Grande do Sul", "RO": "Rondônia", "RR": "Roraima", "SC": "Santa Catarina", "SP": "São Paulo",
    "SE": "Sergipe", "TO": "Tocantins",
}

ORDERS = """
    COPY (
        SELECT f.order_id, f.purchase_date, f.customer_state AS state, n.name AS state_name, g.lat, g.lng,
               f.main_category AS category, f.goods_value, f.freight_value, f.delivery_days, f.days_vs_promise,
               f.is_late::int AS is_late, f.seller_shipped_late::int AS seller_shipped_late,
               f.distance_km, f.review_score, (f.review_score <= 2)::int AS is_bad_review
        FROM marts.fct_orders f
        JOIN state_name n ON n.code = f.customer_state
        JOIN state_center g ON g.state = f.customer_state
        WHERE f.status = 'delivered' AND f.purchase_month BETWEEN '2017-01' AND '2018-08'
        ORDER BY f.purchase_date, f.order_id
    ) TO STDOUT WITH (FORMAT csv, HEADER true)
"""
SELLERS = """
    COPY (
        SELECT seller_id, seller_state, orders, goods_value, late_rate, ship_late_rate, avg_score, sales_decile
        FROM marts.mart_seller_scorecard WHERE orders >= 20 ORDER BY goods_value DESC
    ) TO STDOUT WITH (FORMAT csv, HEADER true)
"""


def main() -> None:
    config.TABLEAU.mkdir(parents=True, exist_ok=True)
    with psycopg.connect(**config.PG) as con, con.cursor() as cur:
        # 临时表：只在这次连接里存在，用完自动消失
        cur.execute("CREATE TEMP TABLE state_name (code text, name text)")
        cur.executemany("INSERT INTO state_name VALUES (%s, %s)", list(STATE_NAMES.items()))
        # 每个州的中心点：用客户邮编坐标的中位数，地图上的圆就画在客户最集中的地方
        cur.execute("""
            CREATE TEMP TABLE state_center AS
            SELECT c.state, percentile_cont(0.5) WITHIN GROUP (ORDER BY z.lat)::numeric(8,4) AS lat,
                   percentile_cont(0.5) WITHIN GROUP (ORDER BY z.lng)::numeric(8,4) AS lng
            FROM raw.customers c JOIN raw.zips z USING (zip) GROUP BY c.state
        """)
        for name, sql in (("orders", ORDERS), ("sellers", SELLERS)):
            path = config.TABLEAU / f"{name}.csv"
            with open(path, "wb") as f, cur.copy(sql) as copy:
                for block in copy:
                    f.write(block)
            rows = sum(1 for _ in open(path, encoding="utf-8")) - 1
            print(f"{path.name:<14}{rows:>8,} 行  {path.stat().st_size / 1e6:.1f} MB")


if __name__ == "__main__":
    main()
