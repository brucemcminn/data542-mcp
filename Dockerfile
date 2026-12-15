FROM public.ecr.aws/lambda/python:3.13

COPY requirements.txt ${LAMBDA_TASK_ROOT}/
RUN pip install --no-cache-dir -r ${LAMBDA_TASK_ROOT}/requirements.txt

COPY server.py lake.py sql_guard.py lambda_handler.py data_definitions.yaml ${LAMBDA_TASK_ROOT}/
COPY pipelines/ ${LAMBDA_TASK_ROOT}/pipelines/

CMD ["lambda_handler.handler"]
