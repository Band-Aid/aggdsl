// Top 10 features by events, last 30 days.
FROM event([source=featureEvents, appId={{APP_ID}}, blacklist="apply"])
TIMESERIES period=dayRange first=now() count=-30
| group by featureId fields { totalEvents=sum(numEvents), visitors=count(visitorId) }
| sort -totalEvents
| limit 10
| merge fields [featureId]
FROM event([source=features, appId={{APP_ID}}])
| select { featureId=id, featureName=name }
endmerge
