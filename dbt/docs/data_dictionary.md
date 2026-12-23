# CDEBite data dictionary

Generated from `data_dictionary/spec.py`, the same spec that produces the dbt YAML. PII levels: **high** = identifies or locates a person, **low** = indirect, **none**.

## Source: `supabase`

CDEBite transactional Postgres database (Supabase), extracted incrementally on updated_at/created_at. Credentials are read from AWS SSM at runtime.

### `raw.supabase__users` — Registered customers.

Owner: Engineering (platform DB) · Known issues: Phone formats inconsistent; deleted accounts still hold PII.

| Column | Raw type | PII | Description |
|---|---|---|---|
| `user_id` | uuid | none | Primary key. |
| `full_name` | text | high | Customer full name. |
| `email` | text | high | Customer email address. |
| `phone_number` | text | high | Phone in ~15 US-style formats; 323 rows start with a literal apostrophe. |
| `city` | text | none | Home city. |
| `signup_at` | timestamptz | none | Account creation time. |
| `account_status` | text | none | active / suspended / deleted (current state). |
| `updated_at` | timestamptz | none | Last change; incremental watermark. |

### `raw.supabase__restaurants` — Partner restaurants.

Owner: Engineering (platform DB) · Known issues: is_active is current state, not history.

| Column | Raw type | PII | Description |
|---|---|---|---|
| `restaurant_id` | uuid | none | Primary key. |
| `restaurant_name` | text | none | Trading name. |
| `cuisine_type` | text | none | One of 7 cuisines. |
| `city` | text | none | City. |
| `street_address` | text | low | Street address. |
| `latitude` | numeric | none | Latitude. |
| `longitude` | numeric | none | Longitude. |
| `avg_prep_time_mins` | int | none | Restaurant's stated average preparation time. |
| `is_active` | bool | none | Current active flag (11 inactive still took October orders). |
| `created_at` | timestamptz | none | Onboarding time. |
| `updated_at` | timestamptz | none | Last change; incremental watermark. |

### `raw.supabase__couriers` — Delivery couriers.

Owner: Engineering (platform DB) · Known issues: No updated_at; watermark on created_at.

| Column | Raw type | PII | Description |
|---|---|---|---|
| `courier_id` | uuid | none | Primary key. |
| `full_name` | text | high | Courier full name. |
| `phone_number` | text | high | Phone, same messy formats as users. |
| `city` | text | none | Operating city. |
| `vehicle_type` | text | none | bicycle / scooter / motorcycle. |
| `created_at` | timestamptz | none | Onboarding time; incremental watermark. |

### `raw.supabase__orders` — Customer orders and lifecycle timestamps.

Owner: Engineering (platform DB) · Known issues: Schema has 2 columns not in README; 2,000 orders never reach a final status.

| Column | Raw type | PII | Description |
|---|---|---|---|
| `order_id` | uuid | none | Primary key. |
| `user_id` | uuid | none | FK to users. |
| `restaurant_id` | uuid | none | FK to restaurants. |
| `delivery_latitude` | numeric | high | Delivery point latitude (not listed in the README). |
| `delivery_longitude` | numeric | high | Delivery point longitude (not listed in the README). |
| `courier_id` | uuid | none | FK to couriers; null while order is 'placed'. |
| `promo_code` | text | none | Promo used; mixed case. |
| `order_status` | text | none | placed / preparing / picked_up / delivered / cancelled. |
| `subtotal_amount` | numeric | none | Sum of item line totals (EUR). |
| `delivery_fee` | numeric | none | Fee charged to customer (EUR). |
| `discount_amount` | numeric | none | Promo discount (EUR). |
| `total_amount` | numeric | none | subtotal + fee - discount (EUR). |
| `placed_at` | timestamptz | none | Order placed. |
| `preparing_at` | timestamptz | none | Restaurant accepted. |
| `picked_up_at` | timestamptz | none | Courier picked up. |
| `delivered_at` | timestamptz | none | Delivered. |
| `cancelled_at` | timestamptz | none | Cancelled. |
| `updated_at` | timestamptz | none | Last change; incremental watermark. |

### `raw.supabase__order_items` — Line items per order.

Owner: Engineering (platform DB) · Known issues: item_category doesn't match item names.

| Column | Raw type | PII | Description |
|---|---|---|---|
| `order_item_id` | uuid | none | Primary key. |
| `order_id` | uuid | none | FK to orders. |
| `item_name` | text | none | Menu item. |
| `item_category` | text | none | Main / Side / Dessert / Drink (assigned at random; unreliable). |
| `quantity` | int | none | Units. |
| `unit_price` | numeric | none | Price per unit (EUR). |
| `line_total` | numeric | none | quantity x unit_price (EUR). |
| `created_at` | timestamptz | none | Same as order placed_at; incremental watermark. |

### `raw.supabase__payments` — Payment attempts (one row per attempt).

Owner: Engineering (platform DB) · Known issues: Retries create multiple rows per order.

| Column | Raw type | PII | Description |
|---|---|---|---|
| `payment_id` | uuid | none | Primary key. |
| `order_id` | uuid | none | FK to orders. |
| `payment_method` | text | none | card / wallet / bank_transfer / cash_on_delivery. |
| `payment_status` | text | none | succeeded / failed. |
| `amount` | numeric | none | Amount attempted (EUR); always equals order total. |
| `currency` | text | none | Always EUR. |
| `provider_txn_ref` | text | low | Payment provider reference. |
| `attempt_number` | int | none | 1 or 2; retry is 15 s after the first attempt. |
| `created_at` | timestamptz | none | Attempt time. |
| `updated_at` | timestamptz | none | Last change; incremental watermark. |

## Staging models: `supabase`

### `staging.stg_supabase__users`

One row per customer, latest version. Phones parsed; PII nulled for deleted accounts (right to erasure).

| Column | Type | PII | Description | Tests |
|---|---|---|---|---|
| `user_id` | string | none | Customer ID (PK). | unique, not_null |
| `full_name` | string | high | Full name; NULL when account_status = deleted. | — |
| `email` | string | high | Lower-cased, trimmed email; NULL when deleted. | — |
| `phone_digits` | string | high | 10-digit national number: apostrophe, punctuation, extension and +1/001 prefix removed; NULL when deleted. | — |
| `phone_extension` | string | high | Extension after 'x', if any. | — |
| `city` | string | none | Home city. | not_null, accepted_values |
| `account_status` | string | none | active / suspended / deleted (current state). | not_null, accepted_values |
| `is_deleted` | boolean | none | account_status = deleted. | not_null |
| `signup_at` | timestamp | none | Account creation (UTC). | not_null |
| `updated_at` | timestamp | none | Last change (UTC). | not_null |

Model tests: `dbt_utils.expression_is_true`

### `staging.stg_supabase__restaurants`

One row per restaurant, latest version.

| Column | Type | PII | Description | Tests |
|---|---|---|---|---|
| `restaurant_id` | string | none | Restaurant ID (PK). | unique, not_null |
| `restaurant_name` | string | none | Trading name. | not_null |
| `cuisine_type` | string | none | Cuisine. | not_null, accepted_values |
| `city` | string | none | City. | not_null, accepted_values |
| `street_address` | string | low | Street address. | — |
| `latitude` | float64 | none | Latitude. | not_null, dbt_utils.accepted_range |
| `longitude` | float64 | none | Longitude. | not_null, dbt_utils.accepted_range |
| `avg_prep_time_mins` | int64 | none | Stated average prep time (minutes). | dbt_utils.accepted_range |
| `is_active` | boolean | none | Current active flag. | not_null |
| `created_at` | timestamp | none | Onboarded (UTC). | not_null |
| `updated_at` | timestamp | none | Last change (UTC). | not_null |

### `staging.stg_supabase__couriers`

One row per courier.

| Column | Type | PII | Description | Tests |
|---|---|---|---|---|
| `courier_id` | string | none | Courier ID (PK). | unique, not_null |
| `full_name` | string | high | Full name. | not_null |
| `phone_digits` | string | high | 10-digit national number (same cleaning as users). | — |
| `phone_extension` | string | high | Extension, if any. | — |
| `city` | string | none | Operating city. | not_null, accepted_values |
| `vehicle_type` | string | none | Vehicle. | not_null, accepted_values |
| `created_at` | timestamp | none | Onboarded (UTC). | not_null |

Model tests: `dbt_utils.expression_is_true`

### `staging.stg_supabase__orders`

One row per order, latest version, with promo normalised and a simplified outcome.

| Column | Type | PII | Description | Tests |
|---|---|---|---|---|
| `order_id` | string | none | Order ID (PK). | unique, not_null |
| `user_id` | string | none | Customer. | not_null, relationships |
| `restaurant_id` | string | none | Restaurant. | not_null, relationships |
| `courier_id` | string | none | Courier; NULL while placed. | relationships |
| `promo_code` | string | none | UPPER(TRIM()) promo code; NULL if none. | accepted_values |
| `order_status` | string | none | Raw status. | not_null, accepted_values |
| `order_outcome` | string | none | delivered / cancelled / incomplete (placed, preparing or picked_up at extraction). | not_null, accepted_values |
| `subtotal_amount` | numeric | none | Items subtotal (EUR). | not_null, dbt_utils.accepted_range |
| `delivery_fee` | numeric | none | Delivery fee (EUR). | not_null, dbt_utils.accepted_range |
| `discount_amount` | numeric | none | Discount (EUR). | not_null, dbt_utils.accepted_range |
| `total_amount` | numeric | none | Charged total (EUR). | not_null, dbt_utils.accepted_range |
| `delivery_latitude` | float64 | high | Delivery point latitude. | — |
| `delivery_longitude` | float64 | high | Delivery point longitude. | — |
| `placed_at` | timestamp | none | Placed (UTC). | not_null |
| `preparing_at` | timestamp | none | Accepted by restaurant (UTC). | — |
| `picked_up_at` | timestamp | none | Picked up (UTC). | — |
| `delivered_at` | timestamp | none | Delivered (UTC). | — |
| `cancelled_at` | timestamp | none | Cancelled (UTC). | — |
| `order_date` | date | none | DATE(placed_at) in UTC; partition key downstream. | not_null |
| `updated_at` | timestamp | none | Last change (UTC). | not_null |

Model tests: `dbt_utils.expression_is_true`

### `staging.stg_supabase__order_items`

One row per order line.

| Column | Type | PII | Description | Tests |
|---|---|---|---|---|
| `order_item_id` | string | none | Line ID (PK). | unique, not_null |
| `order_id` | string | none | Order. | not_null, relationships |
| `item_name` | string | none | Menu item. | not_null |
| `item_category` | string | none | Category (unreliable, do not analyse). | accepted_values |
| `quantity` | int64 | none | Units. | not_null, dbt_utils.accepted_range |
| `unit_price` | numeric | none | Unit price (EUR). | not_null, dbt_utils.accepted_range |
| `line_total` | numeric | none | quantity x unit_price (EUR). | not_null |
| `created_at` | timestamp | none | Created (UTC). | not_null |

Model tests: `dbt_utils.expression_is_true`

### `staging.stg_supabase__payments`

One row per payment attempt.

| Column | Type | PII | Description | Tests |
|---|---|---|---|---|
| `payment_id` | string | none | Attempt ID (PK). | unique, not_null |
| `order_id` | string | none | Order. | not_null, relationships |
| `payment_method` | string | none | Method. | not_null, accepted_values |
| `payment_status` | string | none | Outcome of this attempt. | not_null, accepted_values |
| `amount` | numeric | none | Amount (EUR). | not_null, dbt_utils.accepted_range |
| `currency` | string | none | Currency. | not_null, accepted_values |
| `provider_txn_ref` | string | low | Provider reference. | unique |
| `attempt_number` | int64 | none | Attempt sequence (1, 2). | not_null, dbt_utils.accepted_range |
| `created_at` | timestamp | none | Attempted (UTC). | not_null |
| `updated_at` | timestamp | none | Last change (UTC). | not_null |

## Source: `s3`

Hive-partitioned Parquet in s3://cde-capstone-project/cdebite/ (year=/month=/day=), mirrored to the GCS lake and loaded one partition per Airflow run.

### `raw.s3__app_events` — Mobile/web clickstream events.

Owner: Engineering (app & courier telemetry) · Known issues: event_properties is a JSON string; every session converts, so the funnel is flat.

| Column | Raw type | PII | Description |
|---|---|---|---|
| `event_id` | string | none | Primary key. |
| `session_id` | string | none | App session. |
| `user_id` | string | none | FK to users. |
| `order_id` | string | none | Set only on order_placed events. |
| `restaurant_id` | string | none | Null on app_opened. |
| `event_name` | string | none | app_opened / restaurant_viewed / item_added / checkout_started / order_placed. |
| `event_timestamp` | timestamp (UTC) | none | When the event happened. |
| `ingested_at` | timestamp (UTC) | none | When the platform received it (1-30 s later). |
| `promo_code` | string | none | Promo in use; mixed case. |
| `device_platform` | string | none | android / ios / web. |
| `app_version` | string | none | Changes within 98.6% of sessions; unreliable. |
| `city` | string | none | City. |
| `event_properties` | string (JSON) | none | Always {cart_value, item_count}. |
| `year` | int (path) | none | Partition key from the folder path. |
| `month` | int (path) | none | Partition key from the folder path. |
| `day` | int (path) | none | Partition key from the folder path. |
| `_source_date` | string | none | Partition day (YYYY-MM-DD); reloading a day replaces these rows. |

### `raw.s3__driver_gps_pings` — Courier GPS telemetry during deliveries.

Owner: Engineering (app & courier telemetry) · Known issues: Retry duplicates; battery data is noise.

| Column | Raw type | PII | Description |
|---|---|---|---|
| `ping_id` | string | none | Primary key in theory; 832 retry duplicates. |
| `courier_id` | string | none | FK to couriers. |
| `order_id` | string | none | FK to orders. |
| `ping_timestamp` | timestamp (UTC) | none | Device time of the ping. |
| `received_at` | timestamp (UTC) | none | Server receive time (1-12 s later). |
| `latitude` | double | high | Courier latitude. |
| `longitude` | double | high | Courier longitude. |
| `speed_kmh` | double | none | Speed. |
| `heading_deg` | double | none | Heading 0-360. |
| `accuracy_m` | double | none | GPS accuracy in metres. |
| `courier_status` | string | none | delivering / delivered. |
| `battery_pct` | int | none | Device battery; random noise. |
| `year` | int (path) | none | Partition key from the folder path. |
| `month` | int (path) | none | Partition key from the folder path. |
| `day` | int (path) | none | Partition key from the folder path. |
| `_source_date` | string | none | Partition day (YYYY-MM-DD); reloading a day replaces these rows. |

## Staging models: `s3`

### `staging.stg_s3__app_events`

One row per app event, with JSON properties parsed and promo normalised.

| Column | Type | PII | Description | Tests |
|---|---|---|---|---|
| `event_id` | string | none | Event ID (PK). | unique, not_null |
| `session_id` | string | none | Session. | not_null |
| `user_id` | string | none | Customer. | not_null, relationships |
| `order_id` | string | none | Order (order_placed only). | relationships |
| `restaurant_id` | string | none | Restaurant viewed/ordered from. | — |
| `event_name` | string | none | Funnel stage. | not_null, accepted_values |
| `event_at` | timestamp | none | Event time (UTC). | not_null |
| `ingested_at` | timestamp | none | Platform receive time (UTC). | not_null |
| `event_date` | date | none | DATE(event_at); partition key. | not_null |
| `promo_code` | string | none | UPPER(TRIM()) promo code. | accepted_values |
| `device_platform` | string | none | Platform. | not_null, accepted_values |
| `app_version` | string | none | App version (unreliable within a session). | — |
| `city` | string | none | City. | not_null, accepted_values |
| `cart_value` | numeric | none | JSON_VALUE(event_properties, '$.cart_value'), EUR. | — |
| `item_count` | int64 | none | JSON_VALUE(event_properties, '$.item_count'). | — |

Model tests: `dbt_utils.expression_is_true`

### `staging.stg_s3__driver_gps_pings`

One row per GPS ping after removing retry duplicates (earliest received_at kept).

| Column | Type | PII | Description | Tests |
|---|---|---|---|---|
| `ping_id` | string | none | Ping ID (PK after dedup). | unique, not_null |
| `courier_id` | string | none | Courier. | not_null, relationships |
| `order_id` | string | none | Order being delivered. | not_null, relationships |
| `pinged_at` | timestamp | none | Device time (UTC). | not_null |
| `received_at` | timestamp | none | Server receive time (UTC). | not_null |
| `ping_date` | date | none | DATE(pinged_at); partition key. | not_null |
| `latitude` | float64 | high | Latitude. | not_null, dbt_utils.accepted_range |
| `longitude` | float64 | high | Longitude. | not_null, dbt_utils.accepted_range |
| `speed_kmh` | float64 | none | Speed. | dbt_utils.accepted_range |
| `heading_deg` | float64 | none | Heading. | dbt_utils.accepted_range |
| `accuracy_m` | float64 | none | GPS accuracy (m). | dbt_utils.accepted_range |
| `courier_status` | string | none | Status at ping. | not_null, accepted_values |
| `battery_pct` | int64 | none | Battery % (noise; excluded from analysis). | dbt_utils.accepted_range |

Model tests: `dbt_utils.expression_is_true`

## Source: `sheets`

Four Google Sheets copied into a private Drive and read via the Sheets API with a service account. Every column is landed as STRING; timestamps are UTC.

### `raw.sheets__courier_shifts` — Courier shift roster and pay (Operations).

Owner: Operations · Known issues: 2 blank trailing rows; 'peak' undefined.

| Column | Raw type | PII | Description |
|---|---|---|---|
| `shift_id` | string | none | Primary key (SHF-00001). |
| `courier_id` | string | none | FK to couriers. |
| `city` | string | none | City. |
| `vehicle_type` | string | none | Vehicle. |
| `shift_start_ts` | string | none | Shift start, UTC, no timezone in sheet. |
| `shift_end_ts` | string | none | Shift end, UTC; 565 cross midnight. |
| `base_hourly_rate` | string | none | EUR per hour (12/14/16). |
| `peak_bonus_per_order` | string | none | EUR per peak-hour delivery (1.5/2/3); peak not defined. |

### `raw.sheets__restaurant_contracts` — Commission contract versions per restaurant (Commercial).

Owner: Commercial / Partnerships · Known issues: Two versions per restaurant, switching on 17 Oct.

| Column | Raw type | PII | Description |
|---|---|---|---|
| `contract_id` | string | none | Primary key (CTR-0001). |
| `restaurant_id` | string | none | FK to restaurants. |
| `restaurant_name` | string | none | Name at contract time. |
| `commission_pct` | string | none | Commission % of subtotal. |
| `onboarding_fee` | string | none | One-off fee (150 on first contract, else 0). |
| `effective_from` | string | none | First day the contract applies (inclusive). |
| `effective_to` | string | none | Last day the contract applies (inclusive); 2099-12-31 = open-ended. |

### `raw.sheets__refunds` — Support refunds and disputes (Support / Finance).

Owner: Customer Support / Finance · Known issues: Malformed order IDs.

| Column | Raw type | PII | Description |
|---|---|---|---|
| `ticket_id` | string | none | Primary key (TKT-00001). |
| `order_id` | string | none | FK to orders; 220 rows prefixed '#' and uppercased. |
| `reason` | string | none | cold_food / wrong_order / missing_item / late_delivery. |
| `refund_amount` | string | none | EUR; always 25%, 50% or 100% of order total. |
| `status` | string | none | approved / pending. |
| `created_at` | string | none | Ticket time, UTC. |

### `raw.sheets__promos` — Marketing campaigns and promo terms (Marketing).

Owner: Marketing · Known issues: Code names don't match terms; terms not enforced in orders.

| Column | Raw type | PII | Description |
|---|---|---|---|
| `campaign_promo_id` | string | none | Primary key (CMP-001). |
| `campaign_name` | string | none | Campaign name. |
| `promo_code` | string | none | Code; mixed case. |
| `discount_type` | string | none | percentage / fixed_amount. |
| `discount_value` | string | none | Percent or EUR depending on type. |
| `min_order_subtotal` | string | none | Minimum subtotal (EUR). |
| `start_date` | string | none | Campaign start. |
| `end_date` | string | none | Campaign end. |
| `target_city` | string | none | City or ALL. |

## Staging models: `sheets`

### `staging.stg_sheets__courier_shifts`

One row per courier shift; blank rows removed, strings cast, times UTC.

| Column | Type | PII | Description | Tests |
|---|---|---|---|---|
| `shift_id` | string | none | Shift ID (PK). | unique, not_null |
| `courier_id` | string | none | Courier. | not_null, relationships |
| `city` | string | none | City. | not_null, accepted_values |
| `vehicle_type` | string | none | Vehicle. | not_null, accepted_values |
| `shift_start_at` | timestamp | none | Start (UTC). | not_null |
| `shift_end_at` | timestamp | none | End (UTC). | not_null |
| `shift_hours` | numeric | none | Duration in hours. | not_null, dbt_utils.accepted_range |
| `base_hourly_rate` | numeric | none | EUR per hour. | not_null, dbt_utils.accepted_range |
| `peak_bonus_per_order` | numeric | none | EUR per peak-hour delivery. | not_null, dbt_utils.accepted_range |

Model tests: `dbt_utils.expression_is_true`

### `staging.stg_sheets__restaurant_contracts`

One row per contract version (SCD Type 2 as supplied).

| Column | Type | PII | Description | Tests |
|---|---|---|---|---|
| `contract_id` | string | none | Contract ID (PK). | unique, not_null |
| `restaurant_id` | string | none | Restaurant. | not_null, relationships |
| `restaurant_name` | string | none | Name on contract. | not_null |
| `commission_pct` | numeric | none | Commission % of subtotal. | not_null, dbt_utils.accepted_range |
| `onboarding_fee` | numeric | none | One-off fee (EUR); not per order. | not_null, dbt_utils.accepted_range |
| `valid_from` | date | none | First day valid (inclusive). | not_null |
| `valid_to` | date | none | Last day valid (inclusive); NULL if open-ended (was 2099-12-31). | — |
| `is_current` | boolean | none | valid_to IS NULL. | not_null |

Model tests: `dbt_utils.mutually_exclusive_ranges`

### `staging.stg_sheets__refunds`

One row per refund ticket, with order IDs repaired.

| Column | Type | PII | Description | Tests |
|---|---|---|---|---|
| `ticket_id` | string | none | Ticket ID (PK). | unique, not_null |
| `order_id` | string | none | LOWER(LTRIM(TRIM(order_id), '#')); joins to orders. | unique, not_null, relationships |
| `order_id_raw` | string | none | Order ID as typed in the sheet (kept for reconciliation). | not_null |
| `refund_reason` | string | none | Reason. | not_null, accepted_values |
| `refund_amount` | numeric | none | EUR. | not_null, dbt_utils.accepted_range |
| `refund_status` | string | none | approved / pending; margin uses approved only. | not_null, accepted_values |
| `created_at` | timestamp | none | Ticket created (UTC). | not_null |

### `staging.stg_sheets__promos`

One row per promo campaign.

| Column | Type | PII | Description | Tests |
|---|---|---|---|---|
| `campaign_promo_id` | string | none | Campaign ID (PK). | unique, not_null |
| `campaign_name` | string | none | Name. | not_null |
| `promo_code` | string | none | UPPER(TRIM()) code; joins to orders and events. | unique, not_null, accepted_values |
| `discount_type` | string | none | percentage / fixed_amount. | not_null, accepted_values |
| `discount_value` | numeric | none | Percent or EUR. | not_null, dbt_utils.accepted_range |
| `min_order_subtotal` | numeric | none | Minimum subtotal (EUR). | not_null, dbt_utils.accepted_range |
| `start_date` | date | none | Start. | not_null |
| `end_date` | date | none | End. | not_null |
| `target_city` | string | none | City or ALL. | not_null, accepted_values |

Model tests: `dbt_utils.expression_is_true`

## Load metadata columns (every raw table)

| Column | Type | Description |
|---|---|---|
| `_loaded_at` | timestamp | When the pipeline landed this row in the lake (UTC). Used for source freshness. |
| `_batch_id` | string | Airflow run that loaded the row; joins to ops.ingestion_audit.run_id. |
| `_source_file` | string | GCS object the row was loaded from. |
