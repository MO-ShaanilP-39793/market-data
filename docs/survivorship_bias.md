# Survivorship Bias In TroveLedger Daily Data

Survivorship bias is a major risk when using any dataset built from current or
recent index constituents. If the universe mainly contains companies that are in
major indices today, then delisted firms, failed firms, acquired firms, and past
index members that dropped out may be missing. Models trained on that universe
can learn from winners while underseeing bankruptcies, long-term decliners, and
other unfavorable outcomes.

For TroveLedger-derived daily data, the practical concern is not the OHLCV rows
themselves, but the symbol universe. The dataset includes symbol lists such as
S&P 500, FTSE, DAX, NIFTY, and others. If those lists reflect the membership at
collection time rather than point-in-time historical membership, then a backtest
over prior years implicitly assumes we could have selected today's surviving
constituents in the past. That can inflate returns, reduce apparent drawdowns,
and make features look more predictive than they would be in a live setting.

This matters for EDA too. Summary statistics by symbol or exchange may overstate
liquidity and stability because missing dead or removed symbols are often exactly
the ones with poor performance, low liquidity, corporate actions, trading halts,
or terminal price paths. A model trained on this universe may also generalize
poorly to small caps, distressed names, IPOs, delistings, or changing index
membership.

Recommended handling:

- Treat the processed dataset as a current-constituent or collected-universe
  dataset unless point-in-time membership is added.
- Avoid claiming historically realistic index backtests from this universe
  alone.
- Prefer time-based splits for model evaluation, but remember that time-based
  splits do not remove survivorship bias if the universe is fixed using today's
  constituents.
- Store `source_index`, `exchange`, and any known list date in symbol metadata so
  downstream analysis can label the universe honestly.
- For production-grade backtests, add point-in-time constituent histories and
  include delisted or removed symbols where possible.

In short: the daily prices can be useful for EDA, feature research, and model
prototyping, but the symbol universe should not be treated as a survivorship-free
historical market universe without additional point-in-time membership data.
