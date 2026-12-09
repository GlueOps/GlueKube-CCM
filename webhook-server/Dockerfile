
FROM python:3.15@sha256:53c23e1694e2079144ccbbf3906a1a0738c9ee86afbd16cf82196aa4275f2a5e


WORKDIR /code


COPY ./requirements.txt /code/requirements.txt


RUN pip install --no-cache-dir --upgrade -r /code/requirements.txt


COPY ./app /code/app


CMD ["fastapi", "run", "app/main.py", "--port", "80"]