--
-- DDL replay fixture for SQL Server: database YADAMU_DDL, schema t_msddl.
-- One of each object type that YADAMU replays from the source DDL: alias and table types, sequences, tables (identity, computed,
-- named and unnamed defaults, collation, sparse and rowguid columns), primary keys, unique constraints, indexes (filtered, included
-- columns, descending keys), check constraints, foreign keys (cascading, self referencing), views (a view on a view), functions
-- (scalar, inline and multi-statement), procedures, triggers (AFTER on a table, INSTEAD OF on a view) and a synonym.
-- Rows are loaded, a sequence is advanced and identity values are left with gaps, so replaying the DDL must also restore that state.
-- Requires SQL Server 2017 or later.
--
set nocount on
-- Persisted computed columns and filtered indexes need QUOTED_IDENTIFIER and ANSI_NULLS on; modules keep the settings they were created with.
set quoted_identifier on
set ansi_nulls on
go
if db_id('YADAMU_DDL') is not null
begin
  alter database YADAMU_DDL set single_user with rollback immediate;
  drop database YADAMU_DDL;
end
go
create database YADAMU_DDL
go
use YADAMU_DDL
go
create schema t_msddl
go
create type t_msddl.us_phone from varchar(20) not null
go
create type t_msddl.money_amt from decimal(12,2) null
go
create type t_msddl.order_line_list as table (
  line_no    int          not null primary key
 ,sku        varchar(20)  not null
 ,qty        int          not null check (qty > 0)
)
go
create sequence t_msddl.order_seq as bigint start with 1000 increment by 10 cache 20
go
create sequence t_msddl.ticket_seq as int start with 1 increment by 1 minvalue 1 maxvalue 5 cycle no cache
go
-- Schema bound, deterministic: used by a persisted computed column.
create function t_msddl.fn_full_name(@first nvarchar(50), @last nvarchar(50))
returns nvarchar(101)
with schemabinding
as
begin
  return concat(@last, N', ', @first)
end
go
-- Used by a non-persisted computed column and by a check constraint.
create function t_msddl.fn_tax(@amount decimal(12,2))
returns decimal(12,2)
as
begin
  return round(@amount * 0.0825, 2)
end
go
create table t_msddl.customers (
  customer_id   int               identity(100,5)  not null
 ,first_name    nvarchar(50)      collate Latin1_General_CS_AS not null
 ,last_name     nvarchar(50)      not null
 ,full_name     as t_msddl.fn_full_name(first_name, last_name) persisted
 ,phone         t_msddl.us_phone
 ,email         varchar(320)      null
 ,status        char(1)           not null constraint df_customers_status default ('A')
 ,created       datetime2(3)      not null constraint df_customers_created default (sysutcdatetime())
 ,row_guid      uniqueidentifier  rowguidcol not null constraint df_customers_row_guid default (newsequentialid())
 ,notes         nvarchar(400)     sparse null
 ,constraint pk_customers primary key clustered (customer_id)
 ,constraint ck_customers_status check (status in ('A','I'))
)
go
create unique nonclustered index ux_customers_email on t_msddl.customers (email) where email is not null
go
create nonclustered index ix_customers_name on t_msddl.customers (last_name asc, first_name desc) include (phone, status)
go
create table t_msddl.employees (
  employee_id   int           not null
 ,employee_name nvarchar(100) not null
 ,manager_id    int           null
 ,hired         date          not null default (getdate())
 ,constraint pk_employees primary key (employee_id)
 ,constraint fk_employees_manager foreign key (manager_id) references t_msddl.employees (employee_id)
)
go
create table t_msddl.orders (
  order_id      bigint            not null constraint df_orders_order_id default (next value for t_msddl.order_seq)
 ,customer_id   int               not null
 ,sales_rep     int               null
 ,order_date    date              not null
 ,total         t_msddl.money_amt
 ,tax           as t_msddl.fn_tax(total)
 ,version_stamp rowversion
 ,constraint pk_orders primary key nonclustered (order_id)
 ,constraint fk_orders_customer foreign key (customer_id) references t_msddl.customers (customer_id) on delete cascade
 ,constraint fk_orders_sales_rep foreign key (sales_rep) references t_msddl.employees (employee_id) on delete set null on update cascade
 ,constraint ck_orders_total check (total >= 0 and t_msddl.fn_tax(total) < 10000)
)
go
create clustered index cx_orders_date on t_msddl.orders (order_date, order_id)
go
create table t_msddl.order_lines (
  order_id      bigint        not null
 ,line_no       int           not null
 ,sku           varchar(20)   not null
 ,qty           int           not null
 ,discount      decimal(5,2)  null
 ,constraint pk_order_lines primary key (order_id, line_no)
 ,constraint uq_order_lines_sku unique (order_id, sku)
 ,constraint fk_order_lines_order foreign key (order_id) references t_msddl.orders (order_id) on delete cascade
 ,constraint ck_order_lines_qty check (qty > 0)
 ,check (discount between 0 and 50)
)
go
create table t_msddl.audit_log (
  audit_id      int          identity(1,1) not null primary key
 ,table_name    sysname      not null
 ,action        char(1)      not null
 ,key_value     bigint       null
 ,logged_at     datetime2(3) not null default (sysutcdatetime())
)
go
create table t_msddl."Mixed Case Table" (
  "Key"         int           not null primary key
 ,"select"      nvarchar(30)  null
 ,"Value Text"  varchar(100)  collate Latin1_General_BIN2 null
)
go
create view t_msddl.v_customer_orders
as
select c.customer_id, c.full_name, o.order_id, o.order_date, o.total, o.tax
  from t_msddl.customers c
  join t_msddl.orders o
    on o.customer_id = c.customer_id
go
-- A view on a view: must be created after v_customer_orders.
create view t_msddl.v_big_orders
as
select customer_id, full_name, order_id, total
  from t_msddl.v_customer_orders
 where total > 100
go
create function t_msddl.fn_orders_for(@customer_id int)
returns table
as
return (select order_id, order_date, total from t_msddl.orders where customer_id = @customer_id)
go
create function t_msddl.fn_order_totals()
returns @totals table (customer_id int not null primary key, order_count int not null, order_total decimal(14,2) null)
as
begin
  insert into @totals
  select customer_id, count(*), sum(total) from t_msddl.v_customer_orders group by customer_id
  return
end
go
create procedure t_msddl.usp_add_order @customer_id int, @order_date date, @lines t_msddl.order_line_list readonly
as
begin
  set nocount on
  declare @order_id bigint = next value for t_msddl.order_seq
  insert into t_msddl.orders (order_id, customer_id, order_date, total) values (@order_id, @customer_id, @order_date, 0)
  insert into t_msddl.order_lines (order_id, line_no, sku, qty) select @order_id, line_no, sku, qty from @lines
  select @order_id order_id
end
go
create procedure t_msddl.usp_customer_summary @customer_id int
as
select t.customer_id, t.order_count, t.order_total
  from t_msddl.fn_order_totals() t
 where t.customer_id = @customer_id
go
create trigger t_msddl.trg_orders_audit on t_msddl.orders
after insert, update
as
begin
  set nocount on
  insert into t_msddl.audit_log (table_name, action, key_value)
  select 'orders', case when exists (select 1 from deleted) then 'U' else 'I' end, order_id from inserted
end
go
create trigger t_msddl.trg_v_customer_orders_delete on t_msddl.v_customer_orders
instead of delete
as
begin
  set nocount on
  delete from t_msddl.orders where order_id in (select order_id from deleted)
end
go
create synonym t_msddl.syn_customers for t_msddl.customers
go
--
-- Data
--
insert into t_msddl.customers (first_name, last_name, phone, email, status, notes) values
  (N'Ada',     N'Lovelace', '555-0100', 'ada@example.com',     'A', N'First programmer')
 ,(N'Charles', N'Babbage',  '555-0101', null,                  'A', null)
 ,(N'Grace',   N'Hopper',   '555-0102', 'grace@example.com',   'I', null)
 ,(N'alan',    N'Turing',   '555-0103', 'alan@example.com',    'A', N'Lower case first name (case sensitive collation)')
 ,(N'Edsger',  N'Dijkstra', '555-0104', 'edsger@example.com',  'A', null)
go
-- Leave a gap below the current identity value: the replay must restore the identity seed, not just the rows.
delete from t_msddl.customers where last_name = N'Dijkstra'
go
insert into t_msddl.employees (employee_id, employee_name, manager_id, hired) values
  (1, N'Director', null, '2020-01-06'), (2, N'Manager', 1, '2021-03-01'), (3, N'Rep One', 2, '2022-05-16'), (4, N'Rep Two', 2, '2023-09-04')
go
insert into t_msddl.orders (customer_id, sales_rep, order_date, total) values
  (100, 3, '2026-01-05',  250.00)
 ,(100, 3, '2026-02-11',   19.99)
 ,(105, 4, '2026-02-20', 1200.50)
 ,(110, null, '2026-03-01',  75.25)
 ,(115, 4, '2026-03-15',    0.00)
go
insert into t_msddl.order_lines (order_id, line_no, sku, qty, discount)
select o.order_id, l.line_no, l.sku, l.qty, l.discount
  from t_msddl.orders o
 cross join (values (1, 'SKU-001', 2, null), (2, 'SKU-002', 1, 10.00), (3, 'SKU-003', 5, 0)) l(line_no, sku, qty, discount)
go
declare @lines t_msddl.order_line_list
insert into @lines values (1, 'SKU-100', 3)
exec t_msddl.usp_add_order 105, '2026-04-01', @lines
go
-- Advance the cycling sequence, so its current value differs from its start value.
declare @n int = next value for t_msddl.ticket_seq
set @n = next value for t_msddl.ticket_seq
set @n = next value for t_msddl.ticket_seq
go
insert into t_msddl."Mixed Case Table" ("Key", "select", "Value Text") values (1, N'one', 'Alpha'), (2, null, 'beta')
go
