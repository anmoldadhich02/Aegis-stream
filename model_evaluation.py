"""Evaluate a separate probability estimator on held-out synthetic payments."""
from collections import defaultdict
from pydantic import ValidationError
from events import Transaction
from scenarios import generate


def calibration(amounts, labels, seed, settings):
    # Fit using a separate random stream. Generated identifiers repeat between seeds,
    # so training and evaluation records must stay in separate dictionaries.
    train, outcomes = {}, {}
    for row in generate(500, seed + 100001, **settings):
        if row["kind"] == "confirmation":
            outcomes[row["data"]["event_id"]] = row["data"]["fraud"]
        else:
            try:
                payment = Transaction.model_validate_json(row["data"])
                train[str(payment.event_id)] = payment.amount_minor
            except ValidationError:
                continue
    def bucket(amount):
        return min(amount // 50000, 4)
    training = defaultdict(lambda: [1,2])  # Laplace smoothing for small bins
    for key, amount in train.items():
        group = training[bucket(amount)]
        group[0] += outcomes[key]
        group[1] += 1
    results = defaultdict(lambda: [0,0])
    squared_error = 0
    for key, amount in amounts.items():
        group = bucket(amount)
        n,d = training[group]
        squared_error += (n/d-labels[key])**2
        results[group][0] += labels[key]
        results[group][1] += 1
    return {"brier":squared_error/len(amounts),"bins":[
        {"Amount from (USD)":group*500,"Predicted (%)":round(100*training[group][0]/training[group][1],2),
         "Observed (%)":round(100*positive/total,2),"Payments":total}
        for group,(positive,total) in sorted(results.items())]}
