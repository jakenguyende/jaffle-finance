FROM python:3.12-slim

WORKDIR /app
COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

# dbt packages are installed into the image from the lock file, so runs need no network
ENV DBT_PACKAGES_DIR=/opt/dbt_packages \
    DBT_PROFILES_DIR=/app \
    LANDING_DIR=/app/landing \
    WAREHOUSE_DIR=/app/warehouse \
    INPUT_DIR=/app/data
COPY packages.yml package-lock.yml /opt/build/
# dbt deps needs a project file; a small one instead of ours, so this step reruns only when the package files change
RUN printf 'name: deps\nversion: "1.0.0"\nconfig-version: 2\nprofile: none\npackages-install-path: /opt/dbt_packages\n' > /opt/build/dbt_project.yml \
 && dbt deps --project-dir /opt/build

CMD ["bash", "scripts/run_all.sh"]
