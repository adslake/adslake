"""Report-ready views: performance joined with entity names, statuses and budgets.

Entity attributes come from whichever source is newer: the Stream entity feed or the Ads API
bootstrap. Stream only sends entities changed after subscribing, so without the API bootstrap
most names would be missing.

Amazon DSP and Sponsored Products share the same entity tables; field names differ by ad product
(``deliveryStatus`` vs ``state``, flight budgets vs daily campaign budgets), and the views map both
onto common columns. Budget views use the *current* budget; earlier values are in
``entity_history``.
"""

from __future__ import annotations

import duckdb

VIEWS = [
    # live performance rows (tombstones excluded)
    """create or replace view performance as
       select * from performance_all where not is_deleted""",
    # one current payload per entity: the newer of stream and API
    """create or replace view entities_current as
       select entity_type, entity_id, advertiser_id, parent_id,
              case when stream_payload is null then api_payload
                   when api_payload is null then stream_payload
                   when stream_version >= epoch_ms(api_fetched_at) then stream_payload
                   else api_payload end as payload,
              case when stream_payload is null then 'api'
                   when api_payload is null then 'stream'
                   when stream_version >= epoch_ms(api_fetched_at) then 'stream'
                   else 'api' end as payload_source
       from entities""",
    """create or replace view campaigns as
       select entity_id as campaign_id, advertiser_id,
              json_extract_string(payload, '$.adProduct') as ad_product,
              json_extract_string(payload, '$.name') as campaign_name,
              coalesce(json_extract_string(payload, '$.deliveryStatus'),
                       json_extract_string(payload, '$.state')) as status,
              cast(json_extract(payload, '$.budget.budget') as double) as budget,
              json_extract_string(payload, '$.budget.budgetType') as budget_type,
              json_extract_string(payload, '$.targetingType') as targeting_type,
              json_extract_string(payload, '$.currencyCode') as currency,
              json_extract_string(payload, '$.timeZone') as time_zone,
              payload_source
       from entities_current where entity_type = 'campaign'""",
    """create or replace view flights as
       select entity_id as flight_id, parent_id as campaign_id, advertiser_id,
              cast(json_extract_string(payload, '$.startDate') as date) as start_date,
              cast(json_extract_string(payload, '$.endDate') as date) as end_date,
              cast(json_extract(payload, '$.budget.amount') as double) as budget,
              json_extract_string(payload, '$.budget.currency') as currency
       from entities_current where entity_type = 'flight'""",
    """create or replace view ad_groups as
       select entity_id as ad_group_id, parent_id as campaign_id, advertiser_id,
              json_extract_string(payload, '$.name') as ad_group_name,
              coalesce(json_extract_string(payload, '$.deliveryStatus'),
                       json_extract_string(payload, '$.state')) as status,
              cast(coalesce(json_extract(payload, '$.bid.baseBid'),
                            json_extract(payload, '$.defaultBid')) as double) as default_bid
       from entities_current where entity_type = 'ad_group'""",
    # DSP targets, Sponsored Products keywords and product/auto targets
    """create or replace view targets as
       select entity_id as target_id, parent_id as ad_group_id, advertiser_id,
              case when json_extract_string(payload, '$.keywordText') is not null then 'KEYWORD'
                   when json_extract_string(payload, '$.expressionType') is not null then 'PRODUCT_TARGET'
                   else json_extract_string(payload, '$.type') end as target_type,
              coalesce(json_extract_string(payload, '$.keywordText'),
                       json_extract_string(payload, '$.expression[0].type'),
                       json_extract_string(payload, '$.type')) as target,
              json_extract_string(payload, '$.matchType') as match_type,
              coalesce(json_extract_string(payload, '$.deliveryStatus'),
                       json_extract_string(payload, '$.state')) as status,
              cast(json_extract(payload, '$.bid') as double) as bid
       from entities_current where entity_type = 'target'""",
    # the main business view
    """create or replace view campaign_daily as
       select p.date_value as date, p.advertiser_account_id as advertiser_id,
              p.ad_product_value as ad_product,
              p.campaign_id, c.campaign_name, c.status,
              p.budget_currency_value as currency,
              sum(p.metric_impressions) as impressions,
              sum(p.metric_clicks) as clicks,
              round(sum(p.metric_total_cost), 2) as cost,
              sum(p.metric_purchases) as purchases,
              round(sum(p.metric_sales), 2) as sales,
              round(sum(p.metric_sales) / nullif(sum(p.metric_total_cost), 0), 2) as roas
       from performance p
       left join campaigns c on c.campaign_id = p.campaign_id
       group by all""",
    """create or replace view flight_pacing as
       select f.campaign_id, c.campaign_name, f.flight_id, f.start_date, f.end_date,
              f.currency, f.budget,
              round(coalesce(sum(p.metric_total_cost), 0), 2) as spend,
              round(100 * coalesce(sum(p.metric_total_cost), 0) / nullif(f.budget, 0), 1) as pct_spent
       from flights f
       left join campaigns c on c.campaign_id = f.campaign_id
       left join performance p on p.flight_id = f.flight_id
       group by 1, 2, 3, 4, 5, 6, 7""",
    # Sponsored Products: spend per advertiser-local day against the daily campaign budget
    """create or replace view campaign_budget_daily as
       select p.date_value as date, p.advertiser_account_id as advertiser_id,
              p.campaign_id, c.campaign_name, p.budget_currency_value as currency,
              c.budget as daily_budget,
              round(sum(p.metric_total_cost), 2) as spend,
              round(100 * sum(p.metric_total_cost) / nullif(c.budget, 0), 1) as pct_of_budget
       from performance p
       join campaigns c on c.campaign_id = p.campaign_id
       where c.budget_type = 'DAILY'
       group by 1, 2, 3, 4, 5, 6""",
    # keyword / target performance with names; ACOS = cost / sales
    """create or replace view target_daily as
       select p.date_value as date, p.advertiser_account_id as advertiser_id,
              p.ad_product_value as ad_product, c.campaign_name, g.ad_group_name,
              p.ad_group_target_id as target_id, t.target, t.target_type, t.match_type,
              p.budget_currency_value as currency,
              sum(p.metric_impressions) as impressions,
              sum(p.metric_clicks) as clicks,
              round(sum(p.metric_total_cost), 2) as cost,
              sum(p.metric_purchases) as purchases,
              round(sum(p.metric_sales), 2) as sales,
              round(100 * sum(p.metric_total_cost) / nullif(sum(p.metric_sales), 0), 1) as acos_pct
       from performance p
       left join campaigns c on c.campaign_id = p.campaign_id
       left join ad_groups g on g.ad_group_id = p.ad_group_id
       left join targets t on t.target_id = p.ad_group_target_id
       group by all""",
    # freshness: latest delivered hour per advertiser
    """create or replace view freshness as
       select advertiser_account_id as advertiser_id,
              max(date_value || ' ' || lpad(hour_value::varchar, 2, '0') || ':00') as latest_local_hour,
              max(stream_batch_version) as latest_batch_version
       from performance_all group by 1""",
    # coverage: performance entities with no metadata at all
    """create or replace view missing_metadata as
       select distinct 'campaign' as entity_type, p.campaign_id as entity_id, p.advertiser_account_id as advertiser_id
       from performance_all p left join entities e
         on e.entity_type = 'campaign' and e.entity_id = p.campaign_id
       where e.entity_id is null
       union
       select distinct 'flight', p.flight_id, p.advertiser_account_id
       from performance_all p left join entities e
         on e.entity_type = 'flight' and e.entity_id = p.flight_id
       where e.entity_id is null and p.flight_id is not null
       union
       select distinct 'ad_group', p.ad_group_id, p.advertiser_account_id
       from performance_all p left join entities e
         on e.entity_type = 'ad_group' and e.entity_id = p.ad_group_id
       where e.entity_id is null and p.ad_group_id is not null
       union
       select distinct 'target', p.ad_group_target_id, p.advertiser_account_id
       from performance_all p left join entities e
         on e.entity_type = 'target' and e.entity_id = p.ad_group_target_id
       where e.entity_id is null and p.ad_group_target_id is not null""",
]


def register_views(con: duckdb.DuckDBPyConnection) -> None:
    for sql in VIEWS:
        con.execute(sql)
