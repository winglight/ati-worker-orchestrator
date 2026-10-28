"""ATI generic worker orchestration plane and isolated local connector."""

__all__ = ['create_app']


def __getattr__(name):
    if name == 'create_app':
        from .application import create_app
        globals()[name] = create_app
        return create_app
    raise AttributeError(name)
