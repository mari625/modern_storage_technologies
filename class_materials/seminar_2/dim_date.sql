select tariff_key, tariff_id, tariff_name, valid_from, valid_to
from {{ source('raw', 'tariff_versions') }}