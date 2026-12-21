"""DataFlow — interactive data-quality workspace."""
from pathlib import Path
import pandas as pd
import plotly.express as px
import streamlit as st
from dataflow.engine import load_table, profile, anomalies, summary, clean

st.set_page_config(page_title='DataFlow | Data Quality Studio', page_icon='◈', layout='wide')
st.markdown('''<style>
.stApp { background: #0c1526; }
[data-testid="stMetric"] {background:#152239;border:1px solid #253951;border-radius:14px;padding:16px;}
[data-testid="stMetricValue"] {color:#72e6c3;}
[data-testid="stSidebar"] {background:#101c30;}
.block-container {padding-top:2rem;max-width:1250px;}
</style>''', unsafe_allow_html=True)
st.caption('DATAFLOW / DATA QUALITY STUDIO')
st.title('Turn messy data into reliable insights.')
st.caption('Inspect, validate and transform tabular data — with a transparent audit trail.')
with st.sidebar:
    st.header('Data source')
    source = st.radio('Choose dataset', ['Sample: sales operations', 'Upload your own'])
    st.caption('CSV or XLSX · 10 MB max · 50,000 rows')
    upload = st.file_uploader('Select a file', type=['csv','xlsx']) if source.startswith('Upload') else None
    st.divider()
    st.caption('Demo uses synthetic sales data. Uploads are processed in memory by the app server, not saved by the app. Do not upload confidential information to a public deployment.')
if source.startswith('Upload') and not upload:
    st.info('Choose a CSV or XLSX file to begin.'); st.stop()
try:
    if upload:
        df = load_table(upload.getvalue(), upload.name); name = upload.name
    else:
        name = 'sales_demo.csv'; df = load_table((Path(__file__).parent/'data'/name).read_bytes(), name)
except Exception as exc:
    st.error(f'Unable to read dataset: {exc}'); st.stop()
metrics = summary(df)
st.caption(f'ACTIVE DATASET  ·  {name}')
cols = st.columns(5)
for col, key, label in zip(cols, metrics, ['Rows', 'Columns', 'Missing cells', 'Duplicate rows', 'Outlier flags']):
    col.metric(label, f'{metrics[key]:,}')
quality, explore, transform = st.tabs(['Quality assessment', 'Explore data', 'Clean & export'])
with quality:
    a,b=st.columns([1.1,1])
    with a:
        st.subheader('Column health')
        p=profile(df)
        fig=px.bar(p, y='column', x='missing_pct', orientation='h', color_discrete_sequence=['#46d9b2'], labels={'missing_pct':'Missing (%)','column':''})
        fig.update_layout(template='plotly_dark', margin=dict(l=10,r=10,t=10,b=10), paper_bgcolor='rgba(0,0,0,0)', plot_bgcolor='rgba(0,0,0,0)')
        st.plotly_chart(fig, width='stretch')
    with b:
        st.subheader('Column profile'); st.dataframe(p, hide_index=True, width='stretch')
    st.subheader('Anomaly review')
    st.caption('Tukey 1.5× interquartile range · at least 8 observations and nonzero IQR · row numbers are data rows, excluding the header. Flags require human review.')
    flags=anomalies(df)
    if flags.empty: st.success('No numeric outliers flagged by this rule.')
    else: st.dataframe(flags, hide_index=True, width='stretch')
with explore:
    st.subheader('Explore distributions')
    numeric=list(df.select_dtypes(include='number').columns)
    if numeric:
        chosen=st.selectbox('Numeric field', numeric)
        left,right=st.columns(2)
        with left: st.plotly_chart(px.histogram(df,x=chosen,color_discrete_sequence=['#46d9b2'],template='plotly_dark'),width='stretch')
        with right: st.plotly_chart(px.box(df,y=chosen,color_discrete_sequence=['#46d9b2'],template='plotly_dark'),width='stretch')
    else: st.info('No numeric fields detected.')
    st.subheader('Dataset preview'); st.dataframe(df, width='stretch', height=380)
with transform:
    st.subheader('Cleaning pipeline')
    st.caption('Changes are previewed against the original dataset. Outlier flags are never automatically removed.')
    left,right=st.columns([1,2])
    with left:
        trimming=st.checkbox('Trim whitespace and normalize blanks',value=True)
        duplicate=st.checkbox('Remove exact duplicate rows',value=True)
        strategies = {'Keep original values':'keep','Fill numeric fields with median':'median','Drop incomplete rows':'drop'}
        strategy = strategies[st.radio('Missing values', list(strategies))]
    cleaned, events=clean(df,duplicates=duplicate,whitespace=trimming,missing=strategy)
    with right:
        previous=summary(df); after=summary(cleaned)
        c1,c2,c3=st.columns(3)
        for c,k in zip([c1,c2,c3], ['rows','missing','duplicates']): c.metric(k.title(),after[k],after[k]-previous[k],delta_color='off')
        st.dataframe(pd.DataFrame(events,columns=['operation','affected','unit']),hide_index=True,width='stretch')
    st.dataframe(cleaned,width='stretch',height=300)
    st.download_button('Download cleaned CSV',cleaned.to_csv(index=False).encode('utf-8-sig'),file_name='dataflow_cleaned.csv',mime='text/csv',type='primary')
    st.download_button('Download audit CSV',pd.DataFrame(events,columns=['operation','affected','unit']).to_csv(index=False).encode(),file_name='dataflow_audit.csv',mime='text/csv')
