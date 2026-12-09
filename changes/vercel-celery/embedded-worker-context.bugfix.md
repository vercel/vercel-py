Start the embedded Celery worker without inheriting request context so background Queue operations do not reuse the header from the request that started the worker.
