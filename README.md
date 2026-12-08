<div align="center">

## Aleph-scoring

This software compute a score for a list of server based on specific metrics

</div>


## Installation

Clone the repo
   ```sh
   git clone git@github.com:aleph-im/aleph-scoring.git
   ```

## Usage

run the docker-compose and the application will start automatically
```sh
docker-compose up
```

## Official addresses and data sources

Scores and metrics are published on the `aleph-scoring` channel. The scoring
process reads metrics from the allowed publishers below and reads the CCN/CRN
node data and status from the official Aleph aggregate.

| Role | Address / source | Post type or key | API link |
|---|---|---|---|
| Scoring publisher | `0x6dbc62ED38824BEB3eAd100738a6199ed73e19dC` | `aleph-scoring-scores` | [score messages](https://api2.aleph.im/api/v0/messages.json?addresses=0x6dbc62ED38824BEB3eAd100738a6199ed73e19dC&channels=aleph-scoring) |
| Metrics publisher (active and official allowed sender) | `0xDBCED11DFc1b95cb6683a89e6c7beF32Facfc0F6` | `aleph-network-metrics` | [metrics messages](https://api2.aleph.im/api/v0/messages.json?addresses=0xDBCED11DFc1b95cb6683a89e6c7beF32Facfc0F6&channels=aleph-scoring) |
| Node data source (CCN/CRN list) | `0xF45f6F13BF2A2Eb6Afa83FCC9e530DcF238b5D74` | `corechannel` aggregate | [node data](https://official.aleph.cloud/api/v0/aggregates/0xF45f6F13BF2A2Eb6Afa83FCC9e530DcF238b5D74.json?keys=corechannel) |

Node status (`active`, `inactive`, `dead`) is derived from the allowed metrics
posts above; it does not use a separate status address.

## Update the report

```shell
jupyter nbconvert --execute Node\ Score\ Analysis.ipynb --to html
```

## Run manually

```shell
python aleph_scoring/__main__.py compute-scores --output scores.json
```
