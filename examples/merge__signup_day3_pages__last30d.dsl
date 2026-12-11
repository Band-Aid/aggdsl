// What visitors who signed up in the last 30 days did on day 3 after signup, by page.
// Sign-up = visitor metadata.auto.firstvisit; day 0 = signup day; day 3 = signup day + 3 calendar days.
// Only cohorts old enough to have reached day 3 are included (firstvisit <= today - 3 days).
REQUEST name="PagesOnSignupDay3_Last30d"
RESPONSE mimeType=application/json
FROM event([source=pageEvents, appId={{APP_ID}}, blacklist="apply"])
TIMESERIES period=dayRange first=dateAdd(startOfPeriod("daily", now()), -30, "days") count=31
| filter numEvents > 0
| identified visitorId
| group by visitorId,day,pageId fields { events=sum(numEvents) }
| merge fields [visitorId] mappings { firstVisit=firstvisit }
FROM event([source=visitors])
| select { visitorId=visitorId, firstvisit=metadata.auto.firstvisit }
endmerge
| filter !isNull(firstVisit) && firstVisit >= dateAdd(startOfPeriod("daily", now()), -30, "days") && firstVisit < dateAdd(startOfPeriod("daily", now()), -2, "days")
| eval { signupDay=startOfPeriod("daily", firstVisit) }
| eval { day3=dateAdd(signupDay, 3, "days") }
| filter day == day3
| group by pageId fields { users=count(visitorId), events=sum(events) }
| merge fields [pageId] mappings { pageName=pageName }
FROM event([source=pages, appId={{APP_ID}}])
| select { pageId=id, pageName=name }
endmerge
| sort -users,-events
| limit 50
