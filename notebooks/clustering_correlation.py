import marimo

__generated_with = "0.19.11"
app = marimo.App(width="medium")


@app.cell
def _():
    import marimo as mo

    import polars as pl
    import duckdb 
    import pandas as pd

    import matplotlib.pyplot as plt
    import plotly.express as px
    import seaborn as sns

    return mo, pl


@app.cell
def _(pl):
    national_data = pl.scan_parquet('data/national_data.parquet')
    print(national_data.head().collect())
    print(national_data.count().collect())
    return (national_data,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    # Correlation
    """)
    return


@app.cell
def _(national_data):
    n_unique_names = national_data.unique('name').count().select('count').collect().item()
    n_unique_names
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    There are 115,164 unique names in the dataset, which is too many. Calculating correlations would be computationally heavy. Reducing the number of unique names could help significantly. Using a 90 percent quantile, we can reduce the number by a factor of 10.
    """)
    return


@app.cell
def _(national_data, pl):
    # filter for names whose count is in top 10% 
    (
        national_data
        .group_by('name')
        .agg(pl.col('count').sum())
        .filter(pl.col('count') >= pl.col('count').quantile(0.90))
        .sort(by='count').count()
        .collect(engine='streaming')
    )
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    After filter for top 10 percent, there are 11,517 remaining names.
    """)
    return


@app.cell
def _(national_data, pl):
    (
        national_data
        .group_by('name')
        .agg(pl.col('count').sum())
        .filter(pl.col('count') >= pl.col('count').quantile(0.90))
        .sort(by='count').count()
        .collect(engine='streaming')
    )
    return


@app.cell
def _(pl):
    def top_pct(lf: pl.LazyFrame, quantile: float) -> pl.LazyFrame:
        """
        Reduce number of unique names using quantile
        """
        return (
            lf
            .group_by('name')
            .agg(pl.col('count').sum())
            .filter(pl.col('count') >= pl.col('count').quantile(quantile))
            .sort(by='count')
        )


    return (top_pct,)


@app.cell
def _(national_data, top_pct):
    # Create list of top names that will be used to filter dataframe
    top_names = (
        national_data
        .pipe(top_pct, 0.90)
        .select('name')
        .collect()
        .get_column('name')
        .to_list()
    )
    return (top_names,)


@app.cell
def _(national_data, pl, top_names):
    (
        national_data

        .filter(pl.col('name').is_in(top_names))

        # .pivot(index='year', on='name', on_columns=top_names, values='count')

        .collect(engine='streaming')

        .pivot(index='year', on='name', values='count')
    )
    return


@app.cell
def _():
    return


@app.cell
def _():
    return


if __name__ == "__main__":
    app.run()
