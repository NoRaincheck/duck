All dependency management uses `uv`. Do not use pip or poetry.

## Rules

- Leave `__init__.py` empty
- Keep each module short and succinct. Prefer implementations that are simple (<150 LoC for a method/function)
- Do not use css, just vanilla html when needed
- Do not use Jinja templates. Python string templates/interpolation is sufficient
