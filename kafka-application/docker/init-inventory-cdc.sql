-- Fresh local volume only. Run the project's Inventory DDL as the app owner.
\getenv owner INVENTORY_DB_USER
\getenv owner_password INVENTORY_DB_PASSWORD
\getenv reader CDC_DB_USER
\getenv reader_password CDC_DB_PASSWORD
CREATE ROLE :"owner" LOGIN PASSWORD :'owner_password';
CREATE ROLE :"reader" LOGIN REPLICATION PASSWORD :'reader_password';
GRANT USAGE, CREATE ON SCHEMA public TO :"owner";
SET ROLE :"owner";
\i /opt/inventory/schema.sql
RESET ROLE;
GRANT USAGE ON SCHEMA public TO :"reader";
GRANT SELECT ON public.products, public.reservations TO :"reader";
CREATE PUBLICATION nt132_inventory_pub FOR TABLE public.products, public.reservations WITH (publish = 'insert, update');
