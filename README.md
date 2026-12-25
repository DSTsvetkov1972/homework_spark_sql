# домашнее задание по теме "Spark SQL"

1. Создаём директорию проекта на хосте и переходим в неё:
```
bash
mkdir ~/projects/spark_sql
cd ~/projects/spark_sql
```
2. В директории проекта создаём файл docker-compose.yml
3. Запускаем контейнер

```
bash
docker compouse up -d
```
4. Запускаем pyspark
```
docker exec -it spark-master /opt/spark/bin/pyspark --master local[*]
```

5. Копируем скрипт в pyspark и запускаем
![Результат Task 1](pyspark_shell.png)

6. Открываем новый терминал и копируем результат работы скрипта в папку проекта
```
bash
docker cp spark-master:/opt/spark/work-dir/output ~/projects/spark_sql
```