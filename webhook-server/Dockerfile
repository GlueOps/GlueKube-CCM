
FROM python:3.15@sha256:8592c9bbf1784fcd1527a9da79da79ee3cb292f691f680405ba70839f0f996f0


WORKDIR /code


COPY ./requirements.txt /code/requirements.txt


RUN pip install --no-cache-dir --upgrade -r /code/requirements.txt


COPY ./app /code/app


CMD ["fastapi", "run", "app/main.py", "--port", "80"]