CREATE USER transaction_user WITH PASSWORD 'transaction_password';
CREATE DATABASE transaction_db OWNER transaction_user;

CREATE USER case_user WITH PASSWORD 'case_password';
CREATE DATABASE case_db OWNER case_user;
