select
    p.product_id,
    p.category_name_pt,
    coalesce(t.category_name_en, p.category_name_pt, 'unknown') as category,
    p.name_length,
    p.description_length,
    p.photos_qty,
    p.weight_g,
    p.length_cm * p.height_cm * p.width_cm as volume_cm3
from {{ ref('stg_olist__products') }} as p
left join {{ ref('stg_olist__category_translation') }} as t on p.category_name_pt = t.category_name_pt
