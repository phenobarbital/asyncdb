# Restringir las escrituras de modelos PostgreSQL

1. Exigir filtros estructurados y no vacíos en las cinco rutas de modificación y borrado del driver pg.
2. Enlazar los argumentos del filtro y conservar la identidad original de las filas en las operaciones de instancia.
3. Probar el rechazo antes de acceder a la conexión y comprobar operaciones válidas.
