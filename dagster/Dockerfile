FROM python:3.11

# This makes sure that logs show up immediately instead of being buffered
ENV PYTHONUNBUFFERED=1

RUN pip install --upgrade pip

# Install dagster and any other dependencies your project requires
RUN \
    pip install --no-cache-dir \
        "dagster==1.11.8" \
        "dagster-postgres==0.27.8" \
        "dagster-k8s==0.27.8" \
        "kubernetes>=28.1.0,<31" \
        # add any other dependencies here
        pandas \
        pyyaml

# Copy your Dagster project. You may need to replace the filepath depending on your project structure
COPY . /

# Set the working directory in the container
WORKDIR /user_code/dagster_project/

# Expose the port that your Dagster instance will run on
EXPOSE 80