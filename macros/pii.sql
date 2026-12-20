{# dev and CI read a fake key from a seed; prod reads the KMS-wrapped keyset, which is useless without KMS permission #}
{% macro pii_key_relation() -%}
    {%- if target.type == 'bigquery' -%}
        {{ source('secure', 'pii_keyset') }}
    {%- else -%}
        {{ ref('dev_pii_key') }}
    {%- endif -%}
{%- endmacro %}

{# same value gives the same output, so joins and change tracking still work; dev uses a reversible stand-in #}
{% macro pii_encrypt(column, key_alias='k') -%}
    {%- if target.type == 'bigquery' -%}
        to_base64(deterministic_encrypt(keys.keyset_chain({{ key_alias }}.kms_key_uri, {{ key_alias }}.wrapped_keyset), {{ column }}, ''))
    {%- else -%}
        to_base64(encode({{ key_alias }}.pii_key || '|' || {{ column }}))
    {%- endif -%}
{%- endmacro %}

{% macro pii_decrypt(column, key_alias='k') -%}
    {%- if target.type == 'bigquery' -%}
        deterministic_decrypt_string(keys.keyset_chain({{ key_alias }}.kms_key_uri, {{ key_alias }}.wrapped_keyset), from_base64({{ column }}), '')
    {%- else -%}
        split_part(decode(from_base64({{ column }})), '|', 2)
    {%- endif -%}
{%- endmacro %}
