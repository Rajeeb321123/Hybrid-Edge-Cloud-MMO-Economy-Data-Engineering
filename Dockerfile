# Start with the official Airflow image
FROM apache/airflow:2.8.1

# Switch to the 'root' admin user so we can install system packages
USER root

# Install Java and 'procps' (which PySpark needs to check process status)
RUN apt-get update \
  && apt-get install -y --no-install-recommends default-jre-headless procps \
  && apt-get autoremove -yqq --purge \
  && apt-get clean \
  && rm -rf /var/lib/apt/lists/*

# Explicitly tell PySpark where Java is installed
ENV JAVA_HOME=/usr/lib/jvm/default-java

# Switch back to the standard airflow user for security
USER airflow