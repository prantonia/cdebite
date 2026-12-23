"""Single source of truth for the CDEBite data dictionary.

Generates the dbt source + staging YAML files and a Markdown data dictionary.
Column tuple: (name, type, description, pii, tests)
pii: none | low | high
"""

OWNERS = {
    "supabase": "Engineering (platform DB)",
    "s3": "Engineering (app & courier telemetry)",
    "courier_shifts": "Operations",
    "restaurant_contracts": "Commercial / Partnerships",
    "refunds": "Customer Support / Finance",
    "promos": "Marketing",
}

CITIES = ["Lisbon", "Porto", "Braga", "Coimbra"]
PROMOS = ["WELCOME15", "SAVE20", "LUNCH10", "VIP25", "WEEKEND5"]
META_COLS = [
    ("_loaded_at", "timestamp", "When the pipeline landed this row in the lake (UTC). Used for source freshness.", "none"),
    ("_batch_id", "string", "Airflow run that loaded the row; joins to ops.ingestion_audit.run_id.", "none"),
    ("_source_file", "string", "GCS object the row was loaded from.", "none"),
]

def pk():
    return ["unique", "not_null"]

def rel(model, field):
    return [{"relationships": {"arguments": {"to": f"ref('{model}')", "field": field}}}]

def vals(values, severity=None):
    t = {"accepted_values": {"arguments": {"values": values}}}
    if severity:
        t["accepted_values"]["config"] = {"severity": severity}
    return [t]

def rng(min_v=None, max_v=None, severity=None):
    args = {}
    if min_v is not None: args["min_value"] = min_v
    if max_v is not None: args["max_value"] = max_v
    t = {"dbt_utils.accepted_range": {"arguments": args}}
    if severity:
        t["dbt_utils.accepted_range"]["config"] = {"severity": severity}
    return [t]

NN = ["not_null"]

# SOURCES
# (source, table, raw identifier, description, owner key, freshness, [(col, raw_type, description, pii)], known issues)
SOURCES = {
    "supabase": {
        "description": "CDEBite transactional Postgres database (Supabase), extracted incrementally on updated_at/created_at. Credentials are read from AWS SSM at runtime.",
        "tables": [
            ("users", "Registered customers.", [
                ("user_id", "uuid", "Primary key.", "none"),
                ("full_name", "text", "Customer full name.", "high"),
                ("email", "text", "Customer email address.", "high"),
                ("phone_number", "text", "Phone in ~15 US-style formats; 323 rows start with a literal apostrophe.", "high"),
                ("city", "text", "Home city.", "none"),
                ("signup_at", "timestamptz", "Account creation time.", "none"),
                ("account_status", "text", "active / suspended / deleted (current state).", "none"),
                ("updated_at", "timestamptz", "Last change; incremental watermark.", "none"),
            ], "Phone formats inconsistent; deleted accounts still hold PII."),
            ("restaurants", "Partner restaurants.", [
                ("restaurant_id", "uuid", "Primary key.", "none"),
                ("restaurant_name", "text", "Trading name.", "none"),
                ("cuisine_type", "text", "One of 7 cuisines.", "none"),
                ("city", "text", "City.", "none"),
                ("street_address", "text", "Street address.", "low"),
                ("latitude", "numeric", "Latitude.", "none"),
                ("longitude", "numeric", "Longitude.", "none"),
                ("avg_prep_time_mins", "int", "Restaurant's stated average preparation time.", "none"),
                ("is_active", "bool", "Current active flag (11 inactive still took October orders).", "none"),
                ("created_at", "timestamptz", "Onboarding time.", "none"),
                ("updated_at", "timestamptz", "Last change; incremental watermark.", "none"),
            ], "is_active is current state, not history."),
            ("couriers", "Delivery couriers.", [
                ("courier_id", "uuid", "Primary key.", "none"),
                ("full_name", "text", "Courier full name.", "high"),
                ("phone_number", "text", "Phone, same messy formats as users.", "high"),
                ("city", "text", "Operating city.", "none"),
                ("vehicle_type", "text", "bicycle / scooter / motorcycle.", "none"),
                ("created_at", "timestamptz", "Onboarding time; incremental watermark.", "none"),
            ], "No updated_at; watermark on created_at."),
            ("orders", "Customer orders and lifecycle timestamps.", [
                ("order_id", "uuid", "Primary key.", "none"),
                ("user_id", "uuid", "FK to users.", "none"),
                ("restaurant_id", "uuid", "FK to restaurants.", "none"),
                ("delivery_latitude", "numeric", "Delivery point latitude (not listed in the README).", "high"),
                ("delivery_longitude", "numeric", "Delivery point longitude (not listed in the README).", "high"),
                ("courier_id", "uuid", "FK to couriers; null while order is 'placed'.", "none"),
                ("promo_code", "text", "Promo used; mixed case.", "none"),
                ("order_status", "text", "placed / preparing / picked_up / delivered / cancelled.", "none"),
                ("subtotal_amount", "numeric", "Sum of item line totals (EUR).", "none"),
                ("delivery_fee", "numeric", "Fee charged to customer (EUR).", "none"),
                ("discount_amount", "numeric", "Promo discount (EUR).", "none"),
                ("total_amount", "numeric", "subtotal + fee - discount (EUR).", "none"),
                ("placed_at", "timestamptz", "Order placed.", "none"),
                ("preparing_at", "timestamptz", "Restaurant accepted.", "none"),
                ("picked_up_at", "timestamptz", "Courier picked up.", "none"),
                ("delivered_at", "timestamptz", "Delivered.", "none"),
                ("cancelled_at", "timestamptz", "Cancelled.", "none"),
                ("updated_at", "timestamptz", "Last change; incremental watermark.", "none"),
            ], "Schema has 2 columns not in README; 2,000 orders never reach a final status."),
            ("order_items", "Line items per order.", [
                ("order_item_id", "uuid", "Primary key.", "none"),
                ("order_id", "uuid", "FK to orders.", "none"),
                ("item_name", "text", "Menu item.", "none"),
                ("item_category", "text", "Main / Side / Dessert / Drink (assigned at random; unreliable).", "none"),
                ("quantity", "int", "Units.", "none"),
                ("unit_price", "numeric", "Price per unit (EUR).", "none"),
                ("line_total", "numeric", "quantity x unit_price (EUR).", "none"),
                ("created_at", "timestamptz", "Same as order placed_at; incremental watermark.", "none"),
            ], "item_category doesn't match item names."),
            ("payments", "Payment attempts (one row per attempt).", [
                ("payment_id", "uuid", "Primary key.", "none"),
                ("order_id", "uuid", "FK to orders.", "none"),
                ("payment_method", "text", "card / wallet / bank_transfer / cash_on_delivery.", "none"),
                ("payment_status", "text", "succeeded / failed.", "none"),
                ("amount", "numeric", "Amount attempted (EUR); always equals order total.", "none"),
                ("currency", "text", "Always EUR.", "none"),
                ("provider_txn_ref", "text", "Payment provider reference.", "low"),
                ("attempt_number", "int", "1 or 2; retry is 15 s after the first attempt.", "none"),
                ("created_at", "timestamptz", "Attempt time.", "none"),
                ("updated_at", "timestamptz", "Last change; incremental watermark.", "none"),
            ], "Retries create multiple rows per order."),
        ],
    },
    "s3": {
        "description": "Hive-partitioned Parquet in s3://cde-capstone-project/cdebite/ (year=/month=/day=), mirrored to the GCS lake and loaded one partition per Airflow run.",
        "tables": [
            ("app_events", "Mobile/web clickstream events.", [
                ("event_id", "string", "Primary key.", "none"),
                ("session_id", "string", "App session.", "none"),
                ("user_id", "string", "FK to users.", "none"),
                ("order_id", "string", "Set only on order_placed events.", "none"),
                ("restaurant_id", "string", "Null on app_opened.", "none"),
                ("event_name", "string", "app_opened / restaurant_viewed / item_added / checkout_started / order_placed.", "none"),
                ("event_timestamp", "timestamp (UTC)", "When the event happened.", "none"),
                ("ingested_at", "timestamp (UTC)", "When the platform received it (1-30 s later).", "none"),
                ("promo_code", "string", "Promo in use; mixed case.", "none"),
                ("device_platform", "string", "android / ios / web.", "none"),
                ("app_version", "string", "Changes within 98.6% of sessions; unreliable.", "none"),
                ("city", "string", "City.", "none"),
                ("event_properties", "string (JSON)", "Always {cart_value, item_count}.", "none"),
                ("year", "int (path)", "Partition key from the folder path.", "none"),
                ("month", "int (path)", "Partition key from the folder path.", "none"),
                ("day", "int (path)", "Partition key from the folder path.", "none"),
                ("_source_date", "string", "Partition day (YYYY-MM-DD); reloading a day replaces these rows.", "none"),
            ], "event_properties is a JSON string; every session converts, so the funnel is flat."),
            ("driver_gps_pings", "Courier GPS telemetry during deliveries.", [
                ("ping_id", "string", "Primary key in theory; 832 retry duplicates.", "none"),
                ("courier_id", "string", "FK to couriers.", "none"),
                ("order_id", "string", "FK to orders.", "none"),
                ("ping_timestamp", "timestamp (UTC)", "Device time of the ping.", "none"),
                ("received_at", "timestamp (UTC)", "Server receive time (1-12 s later).", "none"),
                ("latitude", "double", "Courier latitude.", "high"),
                ("longitude", "double", "Courier longitude.", "high"),
                ("speed_kmh", "double", "Speed.", "none"),
                ("heading_deg", "double", "Heading 0-360.", "none"),
                ("accuracy_m", "double", "GPS accuracy in metres.", "none"),
                ("courier_status", "string", "delivering / delivered.", "none"),
                ("battery_pct", "int", "Device battery; random noise.", "none"),
                ("year", "int (path)", "Partition key from the folder path.", "none"),
                ("month", "int (path)", "Partition key from the folder path.", "none"),
                ("day", "int (path)", "Partition key from the folder path.", "none"),
                ("_source_date", "string", "Partition day (YYYY-MM-DD); reloading a day replaces these rows.", "none"),
            ], "Retry duplicates; battery data is noise."),
        ],
    },
    "sheets": {
        "description": "Four Google Sheets copied into a private Drive and read via the Sheets API with a service account. Every column is landed as STRING; timestamps are UTC.",
        "tables": [
            ("courier_shifts", "Courier shift roster and pay (Operations).", [
                ("shift_id", "string", "Primary key (SHF-00001).", "none"),
                ("courier_id", "string", "FK to couriers.", "none"),
                ("city", "string", "City.", "none"),
                ("vehicle_type", "string", "Vehicle.", "none"),
                ("shift_start_ts", "string", "Shift start, UTC, no timezone in sheet.", "none"),
                ("shift_end_ts", "string", "Shift end, UTC; 565 cross midnight.", "none"),
                ("base_hourly_rate", "string", "EUR per hour (12/14/16).", "none"),
                ("peak_bonus_per_order", "string", "EUR per peak-hour delivery (1.5/2/3); peak not defined.", "none"),
            ], "2 blank trailing rows; 'peak' undefined."),
            ("restaurant_contracts", "Commission contract versions per restaurant (Commercial).", [
                ("contract_id", "string", "Primary key (CTR-0001).", "none"),
                ("restaurant_id", "string", "FK to restaurants.", "none"),
                ("restaurant_name", "string", "Name at contract time.", "none"),
                ("commission_pct", "string", "Commission % of subtotal.", "none"),
                ("onboarding_fee", "string", "One-off fee (150 on first contract, else 0).", "none"),
                ("effective_from", "string", "First day the contract applies (inclusive).", "none"),
                ("effective_to", "string", "Last day the contract applies (inclusive); 2099-12-31 = open-ended.", "none"),
            ], "Two versions per restaurant, switching on 17 Oct."),
            ("refunds", "Support refunds and disputes (Support / Finance).", [
                ("ticket_id", "string", "Primary key (TKT-00001).", "none"),
                ("order_id", "string", "FK to orders; 220 rows prefixed '#' and uppercased.", "none"),
                ("reason", "string", "cold_food / wrong_order / missing_item / late_delivery.", "none"),
                ("refund_amount", "string", "EUR; always 25%, 50% or 100% of order total.", "none"),
                ("status", "string", "approved / pending.", "none"),
                ("created_at", "string", "Ticket time, UTC.", "none"),
            ], "Malformed order IDs."),
            ("promos", "Marketing campaigns and promo terms (Marketing).", [
                ("campaign_promo_id", "string", "Primary key (CMP-001).", "none"),
                ("campaign_name", "string", "Campaign name.", "none"),
                ("promo_code", "string", "Code; mixed case.", "none"),
                ("discount_type", "string", "percentage / fixed_amount.", "none"),
                ("discount_value", "string", "Percent or EUR depending on type.", "none"),
                ("min_order_subtotal", "string", "Minimum subtotal (EUR).", "none"),
                ("start_date", "string", "Campaign start.", "none"),
                ("end_date", "string", "Campaign end.", "none"),
                ("target_city", "string", "City or ALL.", "none"),
            ], "Code names don't match terms; terms not enforced in orders."),
        ],
    },
}

# STAGING MODELS
STAGING = {
    "supabase": [
        ("stg_supabase__users", "One row per customer, latest version. Phones parsed; PII nulled for deleted accounts (right to erasure).", "users", [
            ("user_id", "string", "Customer ID (PK).", "none", pk()),
            ("full_name", "string", "Full name; NULL when account_status = deleted.", "high", []),
            ("email", "string", "Lower-cased, trimmed email; NULL when deleted.", "high", []),
            ("phone_digits", "string", "10-digit national number: apostrophe, punctuation, extension and +1/001 prefix removed; NULL when deleted.", "high", []),
            ("phone_extension", "string", "Extension after 'x', if any.", "high", []),
            ("city", "string", "Home city.", "none", NN + vals(CITIES)),
            ("account_status", "string", "active / suspended / deleted (current state).", "none", NN + vals(["active", "suspended", "deleted"])),
            ("is_deleted", "boolean", "account_status = deleted.", "none", NN),
            ("signup_at", "timestamp", "Account creation (UTC).", "none", NN),
            ("updated_at", "timestamp", "Last change (UTC).", "none", NN),
        ]),
        ("stg_supabase__restaurants", "One row per restaurant, latest version.", "restaurants", [
            ("restaurant_id", "string", "Restaurant ID (PK).", "none", pk()),
            ("restaurant_name", "string", "Trading name.", "none", NN),
            ("cuisine_type", "string", "Cuisine.", "none", NN + vals(["Pizza", "Sushi", "Burger", "Thai", "Bowl & Salad", "Indian", "Tacos"])),
            ("city", "string", "City.", "none", NN + vals(CITIES)),
            ("street_address", "string", "Street address.", "low", []),
            ("latitude", "float64", "Latitude.", "none", NN + rng(36.9, 42.2)),
            ("longitude", "float64", "Longitude.", "none", NN + rng(-9.6, -6.1)),
            ("avg_prep_time_mins", "int64", "Stated average prep time (minutes).", "none", rng(0, 120)),
            ("is_active", "boolean", "Current active flag.", "none", NN),
            ("created_at", "timestamp", "Onboarded (UTC).", "none", NN),
            ("updated_at", "timestamp", "Last change (UTC).", "none", NN),
        ]),
        ("stg_supabase__couriers", "One row per courier.", "couriers", [
            ("courier_id", "string", "Courier ID (PK).", "none", pk()),
            ("full_name", "string", "Full name.", "high", NN),
            ("phone_digits", "string", "10-digit national number (same cleaning as users).", "high", []),
            ("phone_extension", "string", "Extension, if any.", "high", []),
            ("city", "string", "Operating city.", "none", NN + vals(CITIES)),
            ("vehicle_type", "string", "Vehicle.", "none", NN + vals(["bicycle", "scooter", "motorcycle"])),
            ("created_at", "timestamp", "Onboarded (UTC).", "none", NN),
        ]),
        ("stg_supabase__orders", "One row per order, latest version, with promo normalised and a simplified outcome.", "orders", [
            ("order_id", "string", "Order ID (PK).", "none", pk()),
            ("user_id", "string", "Customer.", "none", NN + rel("stg_supabase__users", "user_id")),
            ("restaurant_id", "string", "Restaurant.", "none", NN + rel("stg_supabase__restaurants", "restaurant_id")),
            ("courier_id", "string", "Courier; NULL while placed.", "none", rel("stg_supabase__couriers", "courier_id")),
            ("promo_code", "string", "UPPER(TRIM()) promo code; NULL if none.", "none", vals(PROMOS)),
            ("order_status", "string", "Raw status.", "none", NN + vals(["placed", "preparing", "picked_up", "delivered", "cancelled"])),
            ("order_outcome", "string", "delivered / cancelled / incomplete (placed, preparing or picked_up at extraction).", "none", NN + vals(["delivered", "cancelled", "incomplete"])),
            ("subtotal_amount", "numeric", "Items subtotal (EUR).", "none", NN + rng(0)),
            ("delivery_fee", "numeric", "Delivery fee (EUR).", "none", NN + rng(0)),
            ("discount_amount", "numeric", "Discount (EUR).", "none", NN + rng(0)),
            ("total_amount", "numeric", "Charged total (EUR).", "none", NN + rng(0)),
            ("delivery_latitude", "float64", "Delivery point latitude.", "high", []),
            ("delivery_longitude", "float64", "Delivery point longitude.", "high", []),
            ("placed_at", "timestamp", "Placed (UTC).", "none", NN),
            ("preparing_at", "timestamp", "Accepted by restaurant (UTC).", "none", []),
            ("picked_up_at", "timestamp", "Picked up (UTC).", "none", []),
            ("delivered_at", "timestamp", "Delivered (UTC).", "none", []),
            ("cancelled_at", "timestamp", "Cancelled (UTC).", "none", []),
            ("order_date", "date", "DATE(placed_at) in UTC; partition key downstream.", "none", NN),
            ("updated_at", "timestamp", "Last change (UTC).", "none", NN),
        ]),
        ("stg_supabase__order_items", "One row per order line.", "order_items", [
            ("order_item_id", "string", "Line ID (PK).", "none", pk()),
            ("order_id", "string", "Order.", "none", NN + rel("stg_supabase__orders", "order_id")),
            ("item_name", "string", "Menu item.", "none", NN),
            ("item_category", "string", "Category (unreliable, do not analyse).", "none", vals(["Main", "Side", "Dessert", "Drink"])),
            ("quantity", "int64", "Units.", "none", NN + rng(1)),
            ("unit_price", "numeric", "Unit price (EUR).", "none", NN + rng(0)),
            ("line_total", "numeric", "quantity x unit_price (EUR).", "none", NN),
            ("created_at", "timestamp", "Created (UTC).", "none", NN),
        ]),
        ("stg_supabase__payments", "One row per payment attempt.", "payments", [
            ("payment_id", "string", "Attempt ID (PK).", "none", pk()),
            ("order_id", "string", "Order.", "none", NN + rel("stg_supabase__orders", "order_id")),
            ("payment_method", "string", "Method.", "none", NN + vals(["card", "wallet", "bank_transfer", "cash_on_delivery"])),
            ("payment_status", "string", "Outcome of this attempt.", "none", NN + vals(["succeeded", "failed"])),
            ("amount", "numeric", "Amount (EUR).", "none", NN + rng(0)),
            ("currency", "string", "Currency.", "none", NN + vals(["EUR"])),
            ("provider_txn_ref", "string", "Provider reference.", "low", ["unique"]),
            ("attempt_number", "int64", "Attempt sequence (1, 2).", "none", NN + rng(1)),
            ("created_at", "timestamp", "Attempted (UTC).", "none", NN),
            ("updated_at", "timestamp", "Last change (UTC).", "none", NN),
        ]),
    ],
    "s3": [
        ("stg_s3__app_events", "One row per app event, with JSON properties parsed and promo normalised.", "app_events", [
            ("event_id", "string", "Event ID (PK).", "none", pk()),
            ("session_id", "string", "Session.", "none", NN),
            ("user_id", "string", "Customer.", "none", NN + rel("stg_supabase__users", "user_id")),
            ("order_id", "string", "Order (order_placed only).", "none", rel("stg_supabase__orders", "order_id")),
            ("restaurant_id", "string", "Restaurant viewed/ordered from.", "none", []),
            ("event_name", "string", "Funnel stage.", "none", NN + vals(["app_opened", "restaurant_viewed", "item_added", "checkout_started", "order_placed"])),
            ("event_at", "timestamp", "Event time (UTC).", "none", NN),
            ("ingested_at", "timestamp", "Platform receive time (UTC).", "none", NN),
            ("event_date", "date", "DATE(event_at); partition key.", "none", NN),
            ("promo_code", "string", "UPPER(TRIM()) promo code.", "none", vals(PROMOS)),
            ("device_platform", "string", "Platform.", "none", NN + vals(["android", "ios", "web"])),
            ("app_version", "string", "App version (unreliable within a session).", "none", []),
            ("city", "string", "City.", "none", NN + vals(CITIES)),
            ("cart_value", "numeric", "JSON_VALUE(event_properties, '$.cart_value'), EUR.", "none", []),
            ("item_count", "int64", "JSON_VALUE(event_properties, '$.item_count').", "none", []),
        ]),
        ("stg_s3__driver_gps_pings", "One row per GPS ping after removing retry duplicates (earliest received_at kept).", "driver_gps_pings", [
            ("ping_id", "string", "Ping ID (PK after dedup).", "none", pk()),
            ("courier_id", "string", "Courier.", "none", NN + rel("stg_supabase__couriers", "courier_id")),
            ("order_id", "string", "Order being delivered.", "none", NN + rel("stg_supabase__orders", "order_id")),
            ("pinged_at", "timestamp", "Device time (UTC).", "none", NN),
            ("received_at", "timestamp", "Server receive time (UTC).", "none", NN),
            ("ping_date", "date", "DATE(pinged_at); partition key.", "none", NN),
            ("latitude", "float64", "Latitude.", "high", NN + rng(36.9, 42.2)),
            ("longitude", "float64", "Longitude.", "high", NN + rng(-9.6, -6.1)),
            ("speed_kmh", "float64", "Speed.", "none", rng(0, 120)),
            ("heading_deg", "float64", "Heading.", "none", rng(0, 360)),
            ("accuracy_m", "float64", "GPS accuracy (m).", "none", rng(0)),
            ("courier_status", "string", "Status at ping.", "none", NN + vals(["delivering", "delivered"])),
            ("battery_pct", "int64", "Battery % (noise; excluded from analysis).", "none", rng(0, 100)),
        ]),
    ],
    "sheets": [
        ("stg_sheets__courier_shifts", "One row per courier shift; blank rows removed, strings cast, times UTC.", "courier_shifts", [
            ("shift_id", "string", "Shift ID (PK).", "none", pk()),
            ("courier_id", "string", "Courier.", "none", NN + rel("stg_supabase__couriers", "courier_id")),
            ("city", "string", "City.", "none", NN + vals(CITIES)),
            ("vehicle_type", "string", "Vehicle.", "none", NN + vals(["bicycle", "scooter", "motorcycle"])),
            ("shift_start_at", "timestamp", "Start (UTC).", "none", NN),
            ("shift_end_at", "timestamp", "End (UTC).", "none", NN),
            ("shift_hours", "numeric", "Duration in hours.", "none", NN + rng(0, 12)),
            ("base_hourly_rate", "numeric", "EUR per hour.", "none", NN + rng(0)),
            ("peak_bonus_per_order", "numeric", "EUR per peak-hour delivery.", "none", NN + rng(0)),
        ]),
        ("stg_sheets__restaurant_contracts", "One row per contract version (SCD Type 2 as supplied).", "restaurant_contracts", [
            ("contract_id", "string", "Contract ID (PK).", "none", pk()),
            ("restaurant_id", "string", "Restaurant.", "none", NN + rel("stg_supabase__restaurants", "restaurant_id")),
            ("restaurant_name", "string", "Name on contract.", "none", NN),
            ("commission_pct", "numeric", "Commission % of subtotal.", "none", NN + rng(0, 100)),
            ("onboarding_fee", "numeric", "One-off fee (EUR); not per order.", "none", NN + rng(0)),
            ("valid_from", "date", "First day valid (inclusive).", "none", NN),
            ("valid_to", "date", "Last day valid (inclusive); NULL if open-ended (was 2099-12-31).", "none", []),
            ("is_current", "boolean", "valid_to IS NULL.", "none", NN),
        ]),
        ("stg_sheets__refunds", "One row per refund ticket, with order IDs repaired.", "refunds", [
            ("ticket_id", "string", "Ticket ID (PK).", "none", pk()),
            ("order_id", "string", "LOWER(LTRIM(TRIM(order_id), '#')); joins to orders.", "none", ["unique", "not_null"] + rel("stg_supabase__orders", "order_id")),
            ("order_id_raw", "string", "Order ID as typed in the sheet (kept for reconciliation).", "none", NN),
            ("refund_reason", "string", "Reason.", "none", NN + vals(["cold_food", "wrong_order", "missing_item", "late_delivery"])),
            ("refund_amount", "numeric", "EUR.", "none", NN + rng(0)),
            ("refund_status", "string", "approved / pending; margin uses approved only.", "none", NN + vals(["approved", "pending"])),
            ("created_at", "timestamp", "Ticket created (UTC).", "none", NN),
        ]),
        ("stg_sheets__promos", "One row per promo campaign.", "promos", [
            ("campaign_promo_id", "string", "Campaign ID (PK).", "none", pk()),
            ("campaign_name", "string", "Name.", "none", NN),
            ("promo_code", "string", "UPPER(TRIM()) code; joins to orders and events.", "none", ["unique", "not_null"] + vals(PROMOS)),
            ("discount_type", "string", "percentage / fixed_amount.", "none", NN + vals(["percentage", "fixed_amount"])),
            ("discount_value", "numeric", "Percent or EUR.", "none", NN + rng(0)),
            ("min_order_subtotal", "numeric", "Minimum subtotal (EUR).", "none", NN + rng(0)),
            ("start_date", "date", "Start.", "none", NN),
            ("end_date", "date", "End.", "none", NN),
            ("target_city", "string", "City or ALL.", "none", NN + vals(CITIES + ["ALL"])),
        ]),
    ],
}

PHONE_LENGTH = {"dbt_utils.expression_is_true": {
    "arguments": {"expression": "length(phone_digits) = 10"}, "config": {"where": "phone_digits is not null"}}}

MODEL_TESTS = {
    "stg_supabase__users": [PHONE_LENGTH],
    "stg_supabase__couriers": [PHONE_LENGTH],
    "stg_supabase__orders": [{"dbt_utils.expression_is_true": {"arguments": {"expression": "round(subtotal_amount + delivery_fee - discount_amount, 2) = round(total_amount, 2)"}}}],
    "stg_supabase__order_items": [{"dbt_utils.expression_is_true": {"arguments": {"expression": "round(quantity * unit_price, 2) = round(line_total, 2)"}}}],
    "stg_s3__app_events": [{"dbt_utils.expression_is_true": {"arguments": {"expression": "ingested_at >= event_at"}}}],
    "stg_s3__driver_gps_pings": [{"dbt_utils.expression_is_true": {"arguments": {"expression": "received_at >= pinged_at"}}}],
    "stg_sheets__courier_shifts": [{"dbt_utils.expression_is_true": {"arguments": {"expression": "shift_end_at > shift_start_at"}}}],
    "stg_sheets__restaurant_contracts": [{"dbt_utils.mutually_exclusive_ranges": {"arguments": {
        "lower_bound_column": "valid_from", "upper_bound_column": "coalesce(valid_to, date '9999-12-31')",
        "partition_by": "restaurant_id", "gaps": "allowed"}}}],
    "stg_sheets__promos": [{"dbt_utils.expression_is_true": {"arguments": {"expression": "end_date >= start_date"}}}],
}
