Import `Celery` from `celery.app.base` instead of through the lazy `celery`
package proxy, which hides the underlying error when the import fails.
