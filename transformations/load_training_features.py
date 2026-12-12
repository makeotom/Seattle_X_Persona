'''
Makeo Tom
8-5-26
build training data into csv files overtime
responsible for referencing the schedule to load all csv data and save the resuts as training data
'''

import os
from dotenv import load_dotenv
import onebusaway
from onebusaway import OnebusawaySDK
from sortedcontainers import SortedDict
import json
import pandas as pd
from pandas import DataFrame

from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

load_dotenv()
client = OnebusawaySDK()

def get_arrival_status(row: DataFrame, trip_df: DataFrame):
    '''
    given a check time for a stop, check it and build all the rows

    return:
    ['route_id', 'stop_id', 'ride_id', 'stop_seq', 'arrival_time', 'departure_time', 'distance', 'current_time', 'attempted_time']
    '''
    stop_id = row['stop_id']
    check_time = row['check_time']
    route_ids = row['route_ids'][1:-1].replace("'", '').split(', ')

    # determine the interval where we can find the targeted bus
    before = 10
    after = 10

    str_time = check_time.strftime("%Y-%m-%d_%H-%M-%S")
    # there will be some overlap (meaning you will find busses that have already been checked or should be chekd later but it just means more trianing data)
    res = client.arrival_and_departure.list(stop_id=stop_id, minutes_before=before, minutes_after=after, time=str_time)
    if res.code == 200:
        arrivals_json = res.data.entry.to_dict()['arrivalsAndDepartures']
        arrivals_df = pd.json_normalize(arrivals_json)

        if len(arrivals_df) > 0:
            arrivals_df = arrivals_df[(arrivals_df['routeId'].isin(route_ids)) & (arrivals_df['distanceFromStop'] > 0)]

            # get distance in meters of stop
            predicted_df = arrivals_df[arrivals_df['predicted']]

            # select important rows
            arrivals_df = arrivals_df[['routeId', 'stopId', 'tripId', 'stopSequence', 'scheduledArrivalTime', 'scheduledDepartureTime', 'distanceFromStop', 'lastUpdateTime']]
            arrivals_df = arrivals_df.rename(columns={'routeId':'route_id', 'stopId':'stop_id', 'tripId':'ride_id', 'stopSequence':'stop_seq', 'scheduledArrivalTime':'arrival_time', 'scheduledDepartureTime':'departure_time', 'distanceFromStop': 'distance', 'lastUpdateTime': 'current_time'})

            # filter to only choose realtime data
            arrivals_df = arrivals_df[arrivals_df['current_time'] > 0]

            # get the trip id then the average distance field
            
            res_trip_df = pd.json_normalize(res.data.references.to_dict()['trips'])[['id', 'directionId']]
            res_trip_df['directionId'] = pd.to_numeric(res_trip_df['directionId'], errors='coerce')
            arrivals_df = pd.merge(arrivals_df, res_trip_df, how='left', left_on='ride_id', right_on='id')
            arrivals_df = pd.merge(arrivals_df, trip_df[['route_id', 'trip_id', 'average_distance_between_stops']], left_on=['route_id', 'directionId'], right_on=['route_id', 'trip_id'])
            arrivals_df = arrivals_df.drop(columns=['directionId', 'id'])

            # convert timestamp to datetime
            arrivals_df['attempted_time'] = check_time
            arrivals_df['arrival_time'] = pd.to_datetime(arrivals_df['arrival_time'], unit='ms', utc='true').dt.tz_convert('America/Los_Angeles').dt.tz_localize(None)
            arrivals_df['departure_time'] = pd.to_datetime(arrivals_df['departure_time'], unit='ms', utc='true').dt.tz_convert('America/Los_Angeles').dt.tz_localize(None)
            arrivals_df['current_time'] = pd.to_datetime(arrivals_df['current_time'], unit='ms', utc='true').dt.tz_convert('America/Los_Angeles').dt.tz_localize(None)

        return arrivals_df

    return pd.DataFrame()

def load_arrival_status(check_schedule: DataFrame, rush_hour_intervals=[]):
    '''
    return -> ['route_id', 'stop_seq', 'day_type', 'rush_hour_status', 'far_status', 'distance', 'current_time']
    '''
    df = check_schedule

    # (1) get time interval for the last 20 minutes
    from datetime import datetime, timedelta
    c = datetime.now()
    d = c - timedelta(minutes=20)
    current_time = c.strftime('%H:%M')
    current_time_sub = d.strftime('%H:%M')

    # (2) filter most relevant arrivals and departures and get arrival status's
    df = df.set_index('system_check_time')
    df = df.between_time(current_time_sub, current_time)
    df = df.reset_index(drop=False)
    df = df[df['system_check_time'] == df['system_check_time'].min()]
    trip_df = pd.read_csv('./tables/trip.csv')
    df = pd.concat([get_arrival_status(row, trip_df) for _, row in df.iterrows()], ignore_index=True)

    # (3) turn arrival status rows into real features
    # true -> weekday
    df['day_type'] = df['current_time'].dt.weekday <= 4  # (0->weekday 1->weekend)
    # true -> during rush hour
    df['rush_hour_status'] = ~((df['current_time'].dt.time.between(rush_hour_intervals[0], rush_hour_intervals[1])) & (df['current_time'].dt.time.between(rush_hour_intervals[2], rush_hour_intervals[3]))) # 0->not rush hour, 1->rush hour
    # true -> very far away
    df['far_status'] = (df['average_distance_between_stops'] / 2) < df['distance'].abs()

    return df[['route_id', 'stop_seq', 'day_type', 'rush_hour_status', 'far_status', 'distance', 'current_time', 'ride_id', 'stop_id', 'departure_time']]

def load_training_features():
    import datetime
    check_schedule = pd.read_csv('./training/check_schedule.csv', parse_dates=['check_time', 'system_check_time'], date_format='%Y-%m-%d %H:%M:%S')
    check_status = load_arrival_status(check_schedule=check_schedule, rush_hour_intervals=[datetime.time(6, 30), datetime.time(9, 30), datetime.time(15, 0), datetime.time(18, 30)])
    return check_status


def main():
    '''
    run the code xd
    '''
    load_training_features().to_csv('./training/arrival_status.csv', index=False)

if __name__=='__main__':
    main()