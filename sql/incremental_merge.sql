-- ============================================
-- Incremental Load (MERGE)
-- ============================================

MERGE dbo.gold_product_analytics AS target

USING staging_products AS source

ON target.product_id = source.product_id

WHEN MATCHED THEN
UPDATE SET
    target.product_name = source.product_name,
    target.discounted_price = source.discounted_price,
    target.actual_price = source.actual_price,
    target.discount_percentage = source.discount_percentage,
    target.rating = source.rating

WHEN NOT MATCHED THEN

INSERT
(
    product_id,
    product_name,
    category,
    discounted_price,
    actual_price,
    discount_percentage,
    rating,
    rating_count,
    price_saved,
    discount_bucket
)

VALUES
(
    source.product_id,
    source.product_name,
    source.category,
    source.discounted_price,
    source.actual_price,
    source.discount_percentage,
    source.rating,
    source.rating_count,
    source.price_saved,
    source.discount_bucket
);