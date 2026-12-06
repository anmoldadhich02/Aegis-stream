"""Train offline candidates or evaluate serialized candidates against a pinned snapshot."""
import argparse
import json
import os
import platform
import sys
from pathlib import Path
from time import perf_counter_ns
from importlib.metadata import version

import joblib
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from scipy import stats
from sklearn.calibration import calibration_curve
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import (average_precision_score,brier_score_loss,confusion_matrix,
    f1_score,precision_score,recall_score,roc_auc_score,precision_recall_curve)
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler
from xgboost import XGBClassifier

from .data import SEED,VERSION,digest,load,predictors,split


def loss(y,a):
    return int(100*np.sum((y==1)&(a==0)) + 5*np.sum((y==0)&(a==1)))


def metric(y,a,p):
    tn,fp,fn,tp=map(int,confusion_matrix(y,a,labels=[0,1]).ravel())
    interval=stats.binomtest(tp,tp+fn).proportion_ci() if tp+fn else None
    return dict(n=len(y),positive=int(y.sum()),precision=precision_score(y,a,zero_division=0),
        recall=recall_score(y,a,zero_division=0),f1=f1_score(y,a,zero_division=0),
        fpr=fp/(tn+fp) if tn+fp else None,fnr=fn/(tp+fn) if tp+fn else None,
        matrix=[[tn,fp],[fn,tp]],recall_ci=[interval.low,interval.high] if interval else None,
        average_precision=average_precision_score(y,p) if p is not None and y.sum() else None,
        roc_auc=roc_auc_score(y,p) if p is not None and len(np.unique(y))==2 else None,
        brier=brier_score_loss(y,p) if p is not None else None,cost_units=loss(y,a))


def eda(f,x,ix,out):
    d=f.loc[ix].copy()
    y=d.y.astype(int)
    groups=[np.log1p(d.amount[y==i]) for i in (1,0)]
    test=stats.mannwhitneyu(*groups)
    effect=2*test.statistic/(len(groups[0])*len(groups[1]))-1
    fig,ax=plt.subplots(2,2,figsize=(10,7))
    for a,label in zip(groups,["fraud","legitimate"]):
        ax[0,0].hist(a,bins=35,density=True,alpha=.5,label=label)
    ax[0,0].set_xlabel("log(1 + amount)");ax[0,0].legend()
    hour=(d.t//3600).astype(int)
    y.groupby(hour).mean().plot(ax=ax[0,1],ylabel="Fraud fraction",xlabel="Elapsed hour / epoch hour")
    corr=x.loc[ix].assign(outcome=y).corr(method="spearman")
    im=ax[1,0].imshow(corr,vmin=-1,vmax=1,cmap="coolwarm")
    ax[1,0].set_xticks(range(len(corr)),corr.columns,rotation=90,fontsize=7)
    ax[1,0].set_yticks(range(len(corr)),corr.columns,fontsize=7)
    fig.colorbar(im,ax=ax[1,0])
    if "account" in d:
        ax[1,1].hist(d.groupby("account").size(),bins=20);ax[1,1].set_xlabel("Transactions per account")
    else:
        ax[1,1].bar(["legitimate","fraud"],y.value_counts().reindex([0,1]));ax[1,1].set_yscale("log")
    fig.tight_layout();fig.savefig(out/"eda.png");plt.close(fig)
    q1,q3=d.amount.quantile([.25,.75])
    return {"scope":"mature training partition","amount_fraud_median":float(d.amount[y==1].median()),
            "amount_legitimate_median":float(d.amount[y==0].median()),"rank_biserial":effect,
            "mann_whitney_p":float(test.pvalue),"high_amount_iqr_outliers":int((d.amount>q3+1.5*(q3-q1)).sum()),
            "caveat":"Rank test and binomial recall intervals assume independent observations; temporal dependence can understate uncertainty.",
            "features":x.loc[ix].describe().to_dict(),"spearman":corr.to_dict()}


def prob(bundle,x):
    raw=bundle["model"].predict_proba(x)[:,1]
    logit=np.log(np.clip(raw,1e-7,1-1e-7)/np.clip(1-raw,1e-7,1))
    return bundle["calibrator"].predict_proba(logit.reshape(-1,1))[:,1]


def fit(f,x,parts,out):
    train,val,_=parts
    # Three disjoint, ordered validation windows for tuning, calibration and policy.
    v=f.loc[val]; t1,t2=v.t.quantile([1/3,2/3])
    tune=val[v.t<t1]; cal=val[(v.t>=t1)&(v.t<t2)]; policy=val[v.t>=t2]
    y=f.y.fillna(0).astype(int)
    for ix in (tune,cal,policy):
        if y.loc[ix].nunique()!=2: raise ValueError("Validation subwindow has insufficient labels")
    costs={"Amount rule":loss(y.loc[policy].values,(f.loc[policy,"amount"].values>=1000))}
    config={}
    for name in ["Logistic regression","XGBoost"]:
        choices=[]
        for balanced in [False,True]:
            if name=="Logistic regression":
                model=make_pipeline(SimpleImputer(strategy="median"),StandardScaler(),
                    LogisticRegression(class_weight="balanced" if balanced else None,max_iter=400,random_state=SEED))
            else:
                model=XGBClassifier(n_estimators=80,max_depth=3,learning_rate=.08,tree_method="hist",
                         scale_pos_weight=float((len(train)-y.loc[train].sum())/y.loc[train].sum()) if balanced else 1,
                         n_jobs=1,random_state=SEED)
            model.fit(x.loc[train],y.loc[train])
            choices.append((average_precision_score(y.loc[tune],model.predict_proba(x.loc[tune])[:,1]),balanced,model))
        ap,balanced,model=max(choices,key=lambda c:c[0])
        raw=model.predict_proba(x.loc[cal])[:,1].clip(1e-7,1-1e-7)
        calibrator=LogisticRegression(random_state=SEED).fit(np.log(raw/(1-raw)).reshape(-1,1),y.loc[cal])
        bundle={"model":model,"calibrator":calibrator}
        p=prob(bundle,x.loc[policy])
        thresholds=np.r_[0,np.quantile(p,np.linspace(0,1,201)),np.nextafter(1.,2.)]
        cost,threshold=min((loss(y.loc[policy].values,p>=t),float(t)) for t in thresholds)
        bundle["threshold"]=threshold
        artifact=out/(name+".joblib")
        joblib.dump(bundle,artifact)
        assert np.array_equal(p,prob(joblib.load(artifact),x.loc[policy]))
        costs[name]=cost
        config[name]=dict(balanced=balanced,threshold=threshold,tuning_ap=ap,artifact_sha256=digest(artifact))
    return {"selected":min(costs,key=costs.get),"validation_cost":costs,"configuration":config,
            "validation_boundaries":[float(t1),float(t2)],"validation_sizes":list(map(len,(tune,cal,policy)))}


def evaluate(f,x,test,out):
    y=f.loc[test,"y"].astype(int).to_numpy()
    amounts=f.loc[test,"amount"].to_numpy()
    fig,axes=plt.subplots(1,2,figsize=(9,4))
    rows={}
    for name in ("Amount rule","Logistic regression","XGBoost"):
        bundle=None if name=="Amount rule" else joblib.load(out/(name+".joblib"))
        def infer():
            if bundle is None:return amounts>=1000,None
            p=prob(bundle,x.loc[test])
            return p>=bundle["threshold"],p
        a,p=infer()
        times=[]
        for _ in range(5):
            start=perf_counter_ns();infer();times.append((perf_counter_ns()-start)/len(y)/1000)
        row=metric(y,a,p)
        row["batch_us_per_row"]=float(np.median(times))
        row["cohorts"]={label:metric(y[m],a[m],None if p is None else p[m])
                       for label,m in [("below_1000",amounts<1000),("at_least_1000",amounts>=1000)] if m.any()}
        if p is not None:
            obs,pred=calibration_curve(y,p,n_bins=6,strategy="quantile")
            row["calibration"]=[dict(predicted=float(u),observed=float(v)) for u,v in zip(pred,obs)]
            axes[0].plot(pred,obs,"o-",label=name)
            prec,rec,_=precision_recall_curve(y,p);axes[1].plot(rec,prec,label=name)
        rows[name]=row
    axes[0].plot([0,1],[0,1],"k:");axes[0].set(xlabel="Predicted probability",ylabel="Observed fraction")
    axes[1].set(xlabel="Recall",ylabel="Precision");axes[1].legend()
    fig.tight_layout();fig.savefig(out/"evaluation.png");plt.close(fig)
    return rows


def execute(args):
    f,manifest=load(args.source,args.cache,args.gold,args.version)
    parts,bounds=split(f);x=predictors(f)
    out=args.output;out.mkdir(parents=True,exist_ok=True)
    lockfile=out/"manifest.json"
    if args.action=="train":
        manifest.update(features=list(x),feature_version=VERSION,seed=SEED,boundaries=bounds,
            splits=[{"rows":len(i),"fraud":int(f.loc[i,"y"].sum())} for i in parts],
            git=os.environ.get("GITHUB_SHA","local"),cpu=platform.machine(),cpu_count=os.cpu_count(),platform=platform.platform(),
            python=sys.version,packages={p:version(p) for p in ["numpy","pandas","scipy","scikit-learn","matplotlib","joblib","xgboost"]})
        manifest["eda"]=eda(f,x,parts[0],out)
        manifest.update(fit(f,x,parts,out))
        lockfile.write_text(json.dumps(manifest,indent=2))
    else:
        stored=json.loads(lockfile.read_text())
        if stored["sha256"]!=manifest["sha256"] or stored["boundaries"]!=bounds or stored["features"]!=list(x):
            raise ValueError("Evaluation inputs differ from training manifest")
        for name,config in stored["configuration"].items():
            if digest(out/(name+".joblib"))!=config["artifact_sha256"]:raise ValueError("Artifact checksum mismatch")
        rows=evaluate(f,x,parts[2],out)
        report={k:stored[k] for k in ["source","sha256","limitations","raw_rows","rows","fraud","unknown","duplicates","splits","selected","validation_cost","git","boundaries"]}
        report["metrics"]=rows
        (out/"evaluation.json").write_text(json.dumps(report,indent=2))
        (out/"MODEL_CARD.md").write_text(f"# {stored['selected']}\n\nOffline experiment on {stored['source']}. "
            f"Selected by minimum validation cost (5 units per false review, 100 per missed fraud). "
            f"Data SHA-256: {stored['sha256']}. {stored['limitations']}\n\n"
            "See evaluation.json for held-out performance, calibration, cohort metrics and uncertainty. "
            "Use only for offline evaluation. No serving integration.\n")
        print("ML_RESULT "+json.dumps({**{k:v for k,v in report.items() if k!="metrics"},"metrics":{
            k:{a:b for a,b in v.items() if a not in ("cohorts","calibration")} for k,v in rows.items()}}))


if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("action",choices=["train","evaluate"]);p.add_argument("source",choices=["fixture","external","gold"])
    p.add_argument("--cache",type=Path,required=True);p.add_argument("--output",type=Path,required=True)
    p.add_argument("--gold",type=Path);p.add_argument("--version",type=int)
    execute(p.parse_args())
