// Top 10 pages by events, last 30 days.
FROM event([source=pageEvents, appId={{APP_ID}}, blacklist="apply"])
TIMESERIES period=dayRange first=now() count=-30
| group by pageId fields { totalEvents=sum(numEvents), visitors=count(visitorId) }
| sort -totalEvents
| limit 10
| merge fields [pageId]
FROM event([source=pages, appId={{APP_ID}}])
| select { pageId=id, pageName=name }
endmerge
