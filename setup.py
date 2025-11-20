from setuptools import setup, find_packages

setup(
    name="spark_pipeline",       # <-- THIS is your package name
    version="0.1.0",
    packages=find_packages(),    # auto-detects spark_pipeline/
)
