FROM apache/spark:3.5.7-scala2.12-java17-python3-ubuntu

USER root

RUN python3 -m pip install \
    --no-cache-dir \
    --default-timeout=300 \
    --retries 10 \
    jupyterlab==4.4.9 \
    numpy==1.26.4 \
    graphframes-py==0.12.3

# Utiliser les bibliothèques Python de la distribution Spark de l'image.
ENV SPARK_HOME=/opt/spark
ENV PYTHONPATH=/opt/spark/python/lib/pyspark.zip:/opt/spark/python/lib/py4j-0.10.9.7-src.zip

RUN mkdir -p /workspace /home/spark && \
    usermod -d /home/spark spark && \
    chown -R spark:spark /workspace /home/spark

ENV HOME=/home/spark
ENV JUPYTER_CONFIG_DIR=/home/spark/.jupyter
ENV JUPYTER_DATA_DIR=/home/spark/.local/share/jupyter
ENV JUPYTER_RUNTIME_DIR=/home/spark/.local/share/jupyter/runtime

USER spark
WORKDIR /workspace

# Tester aussi l'import qui dépend de NumPy. Le JAR GraphFrames est fourni au lancement.
RUN python3 -c "import numpy, pyspark, pyspark.ml; from graphframes import GraphFrame; from graphframes.classic.graphframe import GraphFrame as Classic; print(pyspark.__version__, numpy.__version__)"
