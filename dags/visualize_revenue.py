import pandas as pd
import matplotlib.pyplot as plt
import matplotlib.dates as mdates

# Load data
csv_path = '/opt/airflow/data/processed/daily_revenue.csv'
df = pd.read_csv(csv_path)
df['date'] = pd.to_datetime(df['date'])

# Filtering to last 30 days for better visualization if dataset is large, 
# or just plotting all. Let's filter to last 6 months to make it readable if it spans years.
# Since we have data from 2020-2024, let's just plot the last 90 days of available data.
last_date = df['date'].max()
start_date = last_date - pd.Timedelta(days=90)
df_subset = df[df['date'] >= start_date]

# Create plot
plt.figure(figsize=(12, 6))
plt.plot(df_subset['date'], df_subset['revenue'], marker='o', linestyle='-', color='b')

plt.title(f'Daily Sales Revenue (Last 90 Days: {start_date.date()} to {last_date.date()})')
plt.xlabel('Date')
plt.ylabel('Revenue ($)')
plt.grid(True)
plt.gca().xaxis.set_major_formatter(mdates.DateFormatter('%Y-%m-%d'))
plt.gca().xaxis.set_major_locator(mdates.DayLocator(interval=7))
plt.gcf().autofmt_xdate() # Rotation

# Save plot
output_path = '/opt/airflow/data/processed/revenue_chart.png'
plt.savefig(output_path)
print(f"Chart saved to {output_path}")
