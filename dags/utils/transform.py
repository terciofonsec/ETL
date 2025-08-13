import pandas as pd


def transform_data(raw_json):
    df = pd.read_json(raw_json)
    df['avg_rate'] = df['rate_float'].mean()
    return df.to_json()