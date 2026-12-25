INSERT INTO {{ sink('typed', 'typed_out') }}
select id, name, vip
from {{ source('typed', 'typed_in') }}
order by "_offset"
