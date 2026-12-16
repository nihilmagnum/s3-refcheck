class CleanupError(RuntimeError):
    """Ошибка сверки или очистки хранилища."""


class PlanChangedError(CleanupError):
    """Подтверждение не соответствует текущему плану очистки."""


class ObjectChangedError(CleanupError):
    """ETag объекта изменился перед удалением."""


class ObjectMissingError(CleanupError):
    """Объект исчез перед удалением."""


class StorageError(CleanupError):
    """Ошибка обращения к хранилищу или подтверждения операции."""


class AccessDeniedError(StorageError):
    """Хранилище отказало в доступе."""
