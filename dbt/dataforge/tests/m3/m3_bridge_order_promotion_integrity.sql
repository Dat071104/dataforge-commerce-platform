with ranked as (
    select
        order_id,
        promotion_id,
        order_promotion_count,
        allocation_weight,
        row_number()
            over (partition by order_id order by promotion_id)
            as promotion_rank,
        count(*) over (partition by order_id) as actual_promotion_count,
        sum(allocation_weight) over (partition by order_id) as total_weight
    from {{ ref('bridge_order_promotion') }}
),

with_prefix as (
    select
        order_id,
        promotion_id,
        order_promotion_count,
        allocation_weight,
        promotion_rank,
        actual_promotion_count,
        total_weight,
        sum(
            case
                when
                    promotion_rank < actual_promotion_count
                    then allocation_weight
                else 0
            end
        ) over (partition by order_id) as preceding_weight
    from ranked
),

violations as (
    select
        order_id,
        promotion_id,
        order_promotion_count,
        actual_promotion_count,
        allocation_weight,
        total_weight,
        preceding_weight
    from with_prefix
    where
        order_promotion_count != actual_promotion_count
        or total_weight != cast(1 as numeric)
        or (
            promotion_rank = actual_promotion_count
            and allocation_weight != cast(1 as numeric) - preceding_weight
        )
)

select * from violations
