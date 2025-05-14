from meteostat import Point, Daily
import pandas as pd
from datetime import datetime

# Define state capitals with their coordinates
state_coords = {
    'Andhra Pradesh': (16.5193, 80.6305),
    'Arunachal Pradesh': (27.0844, 93.6053),
    'Assam': (26.1433, 91.7898),
    'Bihar': (25.5941, 85.1376),
    'Chhattisgarh': (21.2514, 81.6296),
    'Delhi': (28.6139, 77.2090),
    'Goa': (15.4909, 73.8278),
    'Gujarat': (23.2156, 72.6369),
    'Haryana': (30.7333, 76.7794),
    'Himachal Pradesh': (31.1048, 77.1734),
    'Jammu and Kashmir': (34.0837, 74.7973),
    'Jharkhand': (23.3441, 85.3096),
    'Karnataka': (12.9716, 77.5946),
    'Kerala': (8.5241, 76.9366),
    'Madhya Pradesh': (23.2599, 77.4126),
    'Maharashtra': (19.0760, 72.8777),
    'Manipur': (24.8170, 93.9368),
    'Meghalaya': (25.5788, 91.8933),
    'Mizoram': (23.7271, 92.7176),
    'Nagaland': (25.6701, 94.1077),
    'Odisha': (20.2961, 85.8245),
    'Puducherry': (11.9139, 79.8145),
    'Punjab': (30.7333, 76.7794),
    'Sikkim': (27.3314, 88.6138),
    'Tamil Nadu': (13.0827, 80.2707),
    'Telangana': (17.3850, 78.4867),
    'Tripura': (23.8315, 91.2868),
    'Uttar Pradesh': (26.8467, 80.9462),
    'Uttarakhand': (30.3165, 78.0322),
    'West Bengal': (22.5726, 88.3639)
}

# Define date range
start = datetime(1997, 1, 1)
end = datetime(2020, 1, 1)

# Collect historical weather data
all_states_weather = []

for i, (state, (lat, lon)) in enumerate(state_coords.items(), start=1):
    print(f"[{i}/{len(state_coords)}] Fetching for {state}...")
    location = Point(lat, lon)
    data = Daily(location, start, end).fetch()
    
    if not data.empty:
        data = data.copy()
        data['State'] = state
        data['Date'] = data.index
        all_states_weather.append(data)
    else:
        print(f"⚠️ No data for {state} at ({lat}, {lon})")

# Combine into single DataFrame
df_weather = pd.concat(all_states_weather, ignore_index=True)

# Rename and keep relevant columns
df_weather = df_weather.rename(columns={
    'tavg': 'Avg Temp (°C)',
    'tmin': 'Min Temp (°C)',
    'tmax': 'Max Temp (°C)',
    'prcp': 'Precipitation (mm)',
    'wspd': 'Wind Speed (km/h)'
})[['State', 'Date', 'Avg Temp (°C)', 'Min Temp (°C)', 'Max Temp (°C)', 'Precipitation (mm)', 'Wind Speed (km/h)']]

# Save to CSV
output_filename = f'historical_weather_india_2000_2020.csv'
df_weather.to_csv(output_filename, index=False)
print(f"✅ Saved to '{output_filename}'")
