# Flow Analysis

## Purpose
The purpose of this file is to define the desired metrics of this flow analysis project.

## Flow definition

A flow is assembled from a series of continuous packets with the following criterions:
* Packets share the same directional 5-tuple (src ip, dest ip, src port, dest port, protocol)
* The interval between packets cannot exceed 15 seconds. Otherwise, they are considered separate flows. 

## Flow Information

The following should be made available to flows to ensure subsequent metrics can be derived:
* Starting Timestamp
* End Timestamp
* Unique Flow ID
* Accumulated byte count

## Individual Flow Fundamental Metrics

* Duration: floor(End timestamp to second) - floor(Start timestamp to second)
* Flow size: Total byte count


## Second Alignment Rule

A packet is considered in the x-th second bucket if: 

x-th second <= packet appearance timestamp < x+1-th second

## Ground Truth Metrics (1:1 Sampling)
* Duration: floor(End timestamp to second) - floor(Start timestamp to second)
* Flow size: Total byte count
* Online Flow byte per second sending rate:
```
stream with unit time = 1 second:
    compute each flow per-second sending rate (how many bytes transmitted in this second for this flow)
Per-flow average sending rate = Average(per flow per second sending rate) 
Sending rate representation: take the mean(per flow average sending rate) and std dev(per flow average sending rate)
```
* Post-Analysis flow sending rate: Flow byte size / flow duration, where duration uses the second-aligned timestamps above

## Ground Truth Overview

First, record some basic information about ground truth:
* Duration distribution (mean, std. dev, median, and p95)
* Flow byte size distribution (mean, std. dev, median, and p95)
* Online per second flow sending rate: take the mean(per flow average sending rate), std dev(per flow average sending rate), median, and p95
* Post flow byte sending rate: (per-flow byte size / per-flow duration) (mean, std. dev, median, and p95) (Note: Not Mean(per-flow byte size) / Mean(per-flow duration) but Mean(per-flow byte size / per-flow duration))

## Sampling

Since this project is aimed at investigating the effects of different sampling rates on flow metrics, we introduce flow sampling, where packets are sampled according to specified sampling rate.
That is, if sampling rate = 10, then for every 10 packets, we take 1 packet. The sampling policy is to sample 1 packet (the first packet) out of 10 packets ordered temporally. This count does not reset per file. 
Since we construct the flow based on sampled packets, we cannot pre-filter effective packets for analysis.
These sampled packets then form a collection of packets for us to analyse and derive their respective flow metrics, as mentioned earlier. 

However, when we cross-compare different sampling rates, we need some extra terminology to capture the changes to metrics under different sampling rates. 

We introduce the sampling scheme as follows:

First, since a flow cannot contain a packet interval that is longer than 15 seconds, we use 15 seconds as the differentiator.
We separate out the flows with duration that is less than or equal to 15 seconds, and flows with duration more than 15 seconds to analyse separately.
Here, we reference the 1:1 flows to determine which flows have durations less than or equal to 15 seconds, which ones have longer than 15 seconds duration.

Then, we compute metrics commonly referred to as distortion factor. This metric represents overestimation/underestimation of sampled flow metrics against full trace flow metrics. 
Since each flow has their own distortion factors, the way to represent these distortion factors is to calculate their distribution and simply return their mean and standard deviation.
For flow detection rate/flow fragmentation number, simply calculate a number will suffice, as this is an aggregated data. 

### Zero duration flows (Single-packet flows)
The filter of zero duration flows should be done first and foremost; any metrics below should not consider the presence of zero duration flows. 
If cflow duration == 0: Exclude the flow for the subsequent analyses.
If sflow duration == 0: Exclude the flow for subsequent analyses.


### Shared Metrics

For each constructed flow from the sampled set of flows (refered to as sflow for short, whereas the 1:1 flow are referred to as cflows, as in complete flows), map the sflows back to their original cflows.
Assume 
* sflow duration = sd
* sflow byte size * sampling rate = sb
* cflow duration = cd
* cflow byte size = cb

We can compute the following metrics:
* Flow duration underestimation factor = sd / cd
* Flow size underestimation factor = sb / cb for (sb / cb <= 100%) & Flow size over-estimation factor = sb / cb for (sb / cb >= 100%):
```
arr1: overest
arr2: underest
for each sampled flow:
    if sb / cb > 100%:
        overest.append(sb / cb)
    if sb / cb < 100%:
        underest.append(sb / cb)
Flow size overestimation factor: Take overest and compute the mean & standard deviation
Flow size underestimation factor: Take underest and compute the mean & standard deviation
```
* Flow proportion with overestimated flow size = Total number of flows with overestimated flow size / total number of sampled flows
* Flow proportion with underestimated flow size = Total number of flows with underestimated flow size / total number of sampled flows
* Post-Analysis Flow sending rate overestimation factor & flow sending rate underestimation factor:
Note that it is defined only for flows where sd > 0 and cd > 0
```
arr1: overest
arr2: underest
for each sampled flow:
    if (sb / sd) / (cb / cd) > 100%:
        overest.append((sb / sd) / (cb / cd))
    if (sb / sd) / (cb / cd) < 100%:
        underest.append((sb / sd) / (cb / cd))
    (Note: We discard factor that is exactly 100%.)

Flow sending rate overestimation factor: Take overest and compute the mean & standard deviation
Flow sending rate underestimation factor: Take underest and compute the mean & standard deviation
```
* Flow proportion with overestimated Post-Analysis Flow sending rate = Total number of flows overestimated Post-Analysis Flow sending rate / total number of sampled flows
* Flow proportion with underestimated Post-Analysis Flow sending rate = Total number of flows underestimated Post-Analysis Flow sending rate / total number of sampled flows
* Online-Per-Second Flow sending rate underestimation factor & Online-Per-Second Flow sending rate overestimation factor:
```
arr1: per_flow_underest
arr2: per_flow_overest
stream with unit time = 1 second:
    for sampled flows that are still considered present 
    (definition of present: A flow is considered present if: (applicable to all sampling & 1:1 schemes)
    1. In this second, a packet for this flow is sampled/present;
    2. In this second, no packet for this flow is sampled/present, but the time elapsed since the last packet was sampled/present for this flow does not exceed 15s)
        compute each flow per-second sampled sending rate distortion factor ((how many sampled bytes are transmitted in this second for this sflow, 0 included) * sampling rate) / the sflow's mother cflow 1:1 sending rate). 
        if transmitted bytes for both cflow and sflow are 0: (Will only have 0/0 and 0/x cases, as the numerator is the sampled result from the denominator)
            discard this second's sending rate distortion factor (Do not include it in any arrays that will be used to calculate the distribution)
        if sending rate distortion factor = 100%:
            discard this entry
        retained[flow_index].append(sending rate distortion factor)

For each flow:
    flow_avg = average(retained[flow_index])
    if flow_avg > 100%:
        per_flow_overest.append(flow_avg)
    if flow_avg < 100%:
        per_flow_underest.append(flow_avg)
    (Note: A flow is classified only once based on its averaged retained-second factor.)

Flow sending rate overestimation factor: Take per_flow_overest and compute the mean & standard deviation
Flow sending rate underestimation factor: Take per_flow_underest and compute the mean & standard deviation
```
* Flow proportion with overestimated Online-Per-Second Flow sending rate = Total number of flows overestimated Online-Per-Second Flow sending rate / total number of sampled flows
* Flow proportion with underestimated Online-Per-Second Flow sending rate = Total number of flows underestimated Online-Per-Second Flow sending rate / total number of sampled flows
### Special (1:1) Flows having duration of less or equal to 15 seconds

* short Flow detection rate = Number of sampled flows / number of cflows that has duration less than or equal to 15 seconds

### Special (1:1) Flows having duration of more than 15 seconds

* long Flow fragmentation rate = Number of sampled flows / number of cflows that has duration more than 15 seconds
* Sflow fragmentation rate = Number of sampled flows / number sflows' mother cflows.
* long Flow detection rate = Number of sampled flows from unique mother cflows (exclude sibling/fragment sflows) / number of cflows that has duration more than 15 seconds
under the flows that have duration > 15s, a single cflow may be split into multiple parts of sflows. Here, we treat each fragmented sflow as an independent flow, so there may be instances where multiple sflows map back to one single cflow.

