-- Payment Service
CREATE USER payment_user
WITH PASSWORD 'payment_local_password';

CREATE DATABASE payments_db
OWNER payment_user;


-- Wallet Service
CREATE USER wallet_user
WITH PASSWORD 'wallet_local_password';

CREATE DATABASE wallet_db
OWNER wallet_user;


-- Ledger Service
CREATE USER ledger_user
WITH PASSWORD 'ledger_local_password';

CREATE DATABASE ledger_db
OWNER ledger_user;


-- Notification Service
CREATE USER notification_user
WITH PASSWORD 'notification_local_password';

CREATE DATABASE notifications_db
OWNER notification_user;