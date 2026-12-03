select
    order_id,
    count(*) as payment_attempt_count,
    countif(payment_status = 'success') as successful_payment_count,
    countif(payment_status = 'failed') as failed_payment_count,
    sum(payment_amount) as total_attempted_amount,
    sum(
        case
            when payment_status = 'success' then payment_amount
            else numeric '0'
        end
    ) as collected_amount,
    min(
        case
            when payment_status = 'success' then payment_date
        end
    ) as first_paid_date,
    max(payment_date) as last_payment_date
from {{ ref('stg_commerce__payments') }}
group by order_id
