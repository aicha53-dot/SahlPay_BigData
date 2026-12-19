FROM apache/spark:3.5.7-scala2.12-java17-python3-ubuntu

USER root

# Installation de JupyterLab
RUN python3 -m pip install \
    --no-cache-dir \
    --default-timeout=300 \
    --retries 10 \
    jupyterlab==4.4.9

# Configuration de Spark et PySpark
ENV SPARK_HOME=/opt/spark
ENV PYTHONPATH=/opt/spark/python/lib/pyspark.zip:/opt/spark/python/lib/py4j-0.10.9.7-src.zip

# Vérification de PySpark
RUN python3 -c "import pyspark; print('PySpark version:', pyspark.__version__)"

# Configuration du répertoire de travail
RUN mkdir -p /workspace /home/spark && \
    usermod -d /home/spark spark && \
    chown -R spark:spark /workspace /home/spark

# Configuration de Jupyter
ENV HOME=/home/spark
ENV JUPYTER_CONFIG_DIR=/home/spark/.jupyter
ENV JUPYTER_DATA_DIR=/home/spark/.local/share/jupyter
ENV JUPYTER_RUNTIME_DIR=/home/spark/.local/share/jupyter/runtime

USER spark

WORKDIR /workspace