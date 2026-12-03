select
    domain_scope,
    status_code,
    secondary_code,
    is_deleted,
    count(*) as row_count
from {{ ref('dim_junk_flags') }}
group by domain_scope, status_code, secondary_code, is_deleted
having count(*) != 1
