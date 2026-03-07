# dez-homework-6
Module 6 Homework: Batch

### Question 1. Install Spark and PySpark
4.1.1
![spark-version](spark-version.png)

### Question 2. Yellow November 2025: What is the average size of the Parquet (ending with .parquet extension) Files that were created (in MB)?
`uv run python process_yellow.py`
25MB
![average-parquet-size](average-parquet-size.png)

### Question 3. Count records: How many taxi trips were there on the 15th of November?
`uv run python count_2025_11_15.py`
162604

### Question 4. Longest trip: What is the length of the longest trip in the dataset in hours?
`uv run python longest_trip.py`
90.64666666666666

### Question 5. User Interface: Spark's User Interface which shows the application's dashboard runs on which local port?
4040

### Question 6. Least frequent pickup location zone: Using the zone lookup data and the Yellow November 2025 data, what is the name of the LEAST frequent pickup location Zone?
`uv run python least_pickup_zone.py`
Governor's Island/Ellis Island/Liberty Island 1

