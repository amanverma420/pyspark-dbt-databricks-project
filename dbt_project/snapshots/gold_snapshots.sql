{% snapshot dim_customers %}
{{
    config(
        target_database='pysparkcatalog',
        target_schema='gold',
        unique_key='customer_id',
        strategy='timestamp',
        updated_at='last_updated_timestamp'
    )
}}
SELECT * FROM {{ source('silver', 'customers') }}
{% endsnapshot %}

{% snapshot dim_drivers %}
{{
    config(
        target_database='pysparkcatalog',
        target_schema='gold',
        unique_key='driver_id',
        strategy='timestamp',
        updated_at='last_updated_timestamp'
    )
}}
SELECT * FROM {{ source('silver', 'drivers') }}
{% endsnapshot %}

{% snapshot dim_vehicles %}
{{
    config(
        target_database='pysparkcatalog',
        target_schema='gold',
        unique_key='vehicle_id',
        strategy='timestamp',
        updated_at='last_updated_timestamp'
    )
}}
SELECT * FROM {{ source('silver', 'vehicles') }}
{% endsnapshot %}

{% snapshot dim_locations %}
{{
    config(
        target_database='pysparkcatalog',
        target_schema='gold',
        unique_key='location_id',
        strategy='timestamp',
        updated_at='last_updated_timestamp'
    )
}}
SELECT * FROM {{ source('silver', 'locations') }}
{% endsnapshot %}

{% snapshot dim_payments %}
{{
    config(
        target_database='pysparkcatalog',
        target_schema='gold',
        unique_key='payment_id',
        strategy='timestamp',
        updated_at='last_updated_timestamp'
    )
}}
SELECT * FROM {{ source('silver', 'payments') }}
{% endsnapshot %}
