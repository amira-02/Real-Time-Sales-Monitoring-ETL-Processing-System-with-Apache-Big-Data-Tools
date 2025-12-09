# -*- coding: utf-8 -*-
import streamlit as st
import pandas as pd
import os
import time
import plotly.express as px

st.set_page_config(page_title="Ventes en temps réel", layout="wide")
st.title("Ventes en temps réel")
st.markdown("**Mise à jour automatique toutes les secondes**")

chart_placeholder = st.empty()
status_placeholder = st.empty()

last_row_index = 0

while True:
    if not os.path.exists("/tmp/sales_stream.csv"):
        status_placeholder.warning("En attente des données Spark...")
        time.sleep(1)
        continue

    try:
        df = pd.read_csv("/tmp/sales_stream.csv")
        df['Date_Time'] = pd.to_datetime(df['Date_Time'])
        df = df.sort_values('Date_Time')

        # Récupérer seulement les nouvelles lignes
        new_rows = df.iloc[last_row_index:]
        if not new_rows.empty:
            last_row_index = df.shape[0]  # mise à jour de l’index
            status_placeholder.success(f"{last_row_index} lignes affichées - {time.strftime('%H:%M:%S')}")

            fig = px.line(new_rows, x='Date_Time', y='total_sales', markers=True,
                          title="Évolution des ventes en USD")
            chart_placeholder.plotly_chart(fig, use_container_width=True)

    except Exception as e:
        status_placeholder.error(f"Erreur: {e}")

    time.sleep(1)