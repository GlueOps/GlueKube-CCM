
FROM python:3.15@sha256:9a432b7f5e2d651c668113227e93fac71728470ccc792061e903c2f074741028


WORKDIR /code


COPY ./requirements.txt /code/requirements.txt


RUN pip install --no-cache-dir --upgrade -r /code/requirements.txt


COPY ./app /code/app


CMD ["fastapi", "run", "app/main.py", "--port", "80"]