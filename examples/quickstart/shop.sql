create table orders (id int generated always as identity primary key, customer text not null, status text not null, amount numeric(9,2));
insert into orders (customer, status, amount) values ('Ada', 'paid', 12.50), ('Ben', 'new', 7.00);
