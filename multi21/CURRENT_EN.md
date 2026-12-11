# Current research status

2026-12-11 · Exploratory comparison

Across 133 São Paulo state municipalities with records for both gasoline and vehicle natural gas, allocating vehicle gas by the previous year's gasoline shares misallocated 26.47 cubic metres per 100. Population shares misallocated 26.90 cubic metres, a difference of 0.43 cubic metres. This makes the next data decision concrete. Given public population data, which additional records are worth collecting?

## Comparing gasoline and vehicle natural gas in São Paulo

The sample includes municipalities reporting both fuels in the 2023 and 2024 reference years. Explicit zeros were retained and unlisted values treated as unknown. Fuel shares from 2023 or population shares from 2022 were used to allocate reported 2024 volumes. The score is half the sum of absolute differences between forecast and observed shares, scaled per 100 units. It measures how much volume has to be reassigned among municipalities. Lower is better.

| 2024 target | Equal shares | Population shares | Previous-year share of the other fuel | Previous-year share of the target fuel |
| --- | ---: | ---: | ---: | ---: |
| Gasoline, litres to reallocate per 100 litres | 50.11 | 9.47 | 27.11 | 1.73 |
| Vehicle natural gas, cubic metres to reallocate per 100 cubic metres | 68.14 | 26.90 | 26.47 | 4.90 |

After excluding São Paulo, the most populous municipality, the vehicle gas errors were 38.02 for population, 34.65 for gasoline shares and 6.77 for target-fuel shares. The gap depends on the sample. This replay scores each rule on its own. The value added by other-fuel information given population and facility counts remains to be tested. The yearbooks appeared after their reference years, so this was a retrospective replay. [State energy yearbooks](https://semil.sp.gov.br/anuario-de-energeticos-por-municipios-do-estado-de-sao-paulo/) · [Population census](https://sidra.ibge.gov.br/tabela/4709) · [Summary table](data/pilot_summary.csv)

## What the hydrogen and charging records let us test

- Ten hydrogen stations run by one Korean operator sold 255,522 kg in October–December 2024. Weighted by monthly sales, the volume misallocated among stations per 100 kg was 24.96 kg using equal shares, 2.42 kg using September shares and 4.00 kg using pooled July–September shares. The comparison is at station-month scale. [Korean government data](https://www.data.go.kr/data/15090186/fileData.do)
- In the six-city charging replay, peak energy misallocated per 100 kWh in Los Angeles fell from 21.28 kWh using charger counts to 12.10 kWh using 7 days of local records. In Johannesburg it went from 30.42 to 30.01. The week covered every area in the released sample of each city, and the released energy includes estimates and imputations. In a separate five-city leave-one-city-out comparison, adding historical generic OSM fuel markers improved the geography model in 3 cities. Melbourne alone also beat allocation by charger counts. [Charging data](https://doi.org/10.5281/zenodo.15814263) · [Six-city comparison figure](figures/ev_peak_allocation.png)

The figure compares peak energy allocation across 5 km grid cells. It scores the 220 highest-energy hours in each city in July–September 2023, weighted by hourly energy. The project figure uses Zihan Guo's CHARGED v3 (CC BY 4.0), aggregates station groups to grids and computes allocation errors. [License](https://creativecommons.org/licenses/by/4.0/)

## Next comparison · Planned

First identify a panel with credible usage labels that supports geographic holdouts. Fix the areas, forecast date, units and available inputs. Start with population and target-fuel facility counts. Compare adding other-fuel sales or locations with adding a small sample of recent target-fuel observations under the same budget. Use only data available at the forecast date and score each withheld area against the remaining independent labels. Report each option's improvement over baseline using the same error metric, along with collection costs and variation across holdouts. Buying other-fuel data is worth considering if it consistently improves performance under the same budget. The earlier French experiment measured later registry appearances and remains a separate research lead.
