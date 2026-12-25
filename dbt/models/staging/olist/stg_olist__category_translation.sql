select distinct on (product_category_name)
    product_category_name as category_name_pt,
    product_category_name_english as category_name_en
from {{ source('raw', 'olist_category_translation') }}
order by product_category_name asc, _loaded_at desc
