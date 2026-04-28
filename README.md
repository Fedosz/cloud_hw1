# Mart City Top Products

Домашнее задание.

Проект собирает витрину `mart_city_top_products` по трём таблицам:



- `users`

- `orders`

- `products`



В коде:



1. считается `revenue = qty * price`

2. данные объединяются через `join`

3. считаются метрики по городу и товару

4. для каждого города выбираются Top-2 товара по выручке

5. результат сохраняется в Parquet

6. результат читается обратно и выводится на экран



## Структура проекта



```text

mart_city_top_products/

├── README.md

├── requirements.txt

├── src/

│   └── mart\_city\_top\_products.py

├── notebooks/

│   └── mart\_city\_top\_products\_zeppelin.py

└── results/

│   └── sample\_output.txt

