FROM jupyter/pyspark-notebook:spark-3.5.0

USER root


RUN pip install --no-cache-dir \
    pandas \
    pyarrow \
    scikit-learn \
    pyyaml \
    matplotlib \
    seaborn \
    pyspark==3.5.0 \
    pytest \
    tabulate

USER ${NB_UID}

WORKDIR /home/jovyan/work