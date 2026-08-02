import os
import time

import pandas as pd
import psycopg
import streamlit as st

st.set_page_config(page_title="Payment Fraud Monitor", page_icon="🛡️", layout="wide")
st.title("🛡️ Real-time Payment Fraud Monitor")
st.caption("Auto-refresh mỗi 5 giây · event-time payment stream")


@st.cache_resource
def connection() -> psycopg.Connection:
    return psycopg.connect(os.environ["POSTGRES_DSN"], autocommit=True)


conn = connection()
window_hours = st.selectbox(
    "Khoảng thời gian",
    options=[1, 24, 168],
    format_func=lambda hours: {1: "1 giờ", 24: "24 giờ", 168: "7 ngày"}[hours],
    index=1,
)
summary = pd.read_sql_query(
    """
    SELECT
      COUNT(*) AS total_transactions,
      COUNT(*) FILTER (WHERE is_suspicious) AS suspicious_transactions,
      COALESCE(SUM(amount), 0) AS total_volume,
      ROUND(100.0 * COUNT(*) FILTER (WHERE is_suspicious)
            / NULLIF(COUNT(*), 0), 2) AS fraud_rate
    FROM transactions
    WHERE event_time >= NOW() - (%s * INTERVAL '1 hour')
    """,
    conn,
    params=(window_hours,),
)

row = summary.iloc[0]
columns = st.columns(4)
columns[0].metric(f"Transactions ({window_hours}h)", int(row["total_transactions"]))
columns[1].metric(f"Suspicious ({window_hours}h)", int(row["suspicious_transactions"]))
columns[2].metric(f"Volume ({window_hours}h)", f"${float(row['total_volume']):,.2f}")
columns[3].metric("Alert rate", f"{float(row['fraud_rate'] or 0):.2f}%")

left, right = st.columns([3, 2])
with left:
    st.subheader("Throughput theo phút")
    throughput = pd.read_sql_query(
        """
        SELECT date_trunc('minute', event_time) AS minute, COUNT(*) AS transactions
        FROM transactions
        WHERE event_time >= NOW() - (%s * INTERVAL '1 hour')
        GROUP BY 1 ORDER BY 1
        """,
        conn,
        params=(window_hours,),
    )
    if not throughput.empty:
        st.line_chart(throughput.set_index("minute"))

with right:
    st.subheader("Alerts theo rule")
    rules = pd.read_sql_query(
        """
        SELECT rule_name, COUNT(*) AS alerts
        FROM fraud_alerts
        WHERE created_at >= NOW() - (%s * INTERVAL '1 hour')
        GROUP BY rule_name ORDER BY alerts DESC
        """,
        conn,
        params=(window_hours,),
    )
    if not rules.empty:
        st.bar_chart(rules.set_index("rule_name"))

st.subheader("Cảnh báo mới nhất")
alerts = pd.read_sql_query(
    """
    SELECT a.created_at, a.severity, a.rule_name, t.account_id, t.card_id,
           t.amount, t.currency, t.country, a.reason
    FROM fraud_alerts a
    JOIN transactions t USING (event_id)
    ORDER BY a.created_at DESC
    LIMIT 100
    """,
    conn,
)
st.dataframe(alerts, use_container_width=True, hide_index=True)

time.sleep(5)
st.rerun()
