INSERT INTO wallets (
    id,
    customer_id,
    balance,
    currency,
    status
)
VALUES
(
    '11111111-1111-4111-8111-111111111111',
    'aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa',
    500000,
    'INR',
    'ACTIVE'
),
(
    '22222222-2222-4222-8222-222222222222',
    'bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb',
    100000,
    'INR',
    'ACTIVE'
)
ON CONFLICT (id) DO NOTHING;