#!/usr/bin/env python3
"""Optimized pure-Python VLESS+WS forwarder (single file, stdlib only).

Variables (same names as before, in .env or panel):
  UUID (required), BOT_TOKEN, CHAT_ID, EDGE_HOST, EDGE_KEY,
  NAME, WS_PATH (default /api/v1/stream), TUNNEL=0 to disable tunnel,
  DOMAIN for direct-mode link, SERVER_PORT/PORT from platform.

Optimizations vs the earlier hand-written version:
  * TCP_NODELAY on both sockets (kills Nagle/delayed-ACK stalls)
  * 256KB reads, header+payload go out in one write
  * 256KB socket buffers, drain only past a high-water mark
  * Correct WebSocket GUID, early-data (ed) support in the link
  * cloudflared from oooen/ssss mirrors, --protocol http2,
    --edge-ip-version auto
"""
import asyncio
import base64
import hashlib
import json
import os
import platform
import re
import socket
import struct
import subprocess
import threading
import time
import urllib.request
import zlib
from pathlib import Path
from urllib.parse import quote


def load_dotenv():
    for candidate in (Path(".env"), Path(__file__).resolve().parent / ".env"):
        try:
            lines = candidate.read_text(encoding="utf-8").splitlines()
        except OSError:
            continue
        for line in lines:
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                key, value = line.split("=", 1)
                os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))
        break


load_dotenv()
ENV = os.environ
PORT = int(ENV.get("SERVER_PORT") or ENV.get("PORT") or "8080")
WS_PATH = ENV.get("WS_PATH", "/api/v1/stream")
UUID_TEXT = ENV.get("UUID", "").lower()
try:
    UUID_BYTES = bytes.fromhex(UUID_TEXT.replace("-", ""))
    if len(UUID_BYTES) != 16:
        UUID_BYTES = None
except ValueError:
    UUID_BYTES = None

PAGE = zlib.decompress(base64.b85decode(
    "c-p;v%W@mZneJXskw&{4<OqNO@FI#J(AKrpwj`@Xwl$6pML1EF1(aB*D%FJ`Of$l(iCIpJXK@xj4{&y8R<rk`=t<`L|IDllP#`I{"
    "XTlZ<7P2z)zh5)^<QHz_WUE+-dA0~9C-hSUGMtTDDs16zCEdx%LS<4obD5+n8@KYz>mIet(@-wdxOL&HWgI10OE^)OsSu-<zMIX*"
    "uDb9Y)#X1re&}bu47#Z!12rCCip<XfHF<+K=hMV@XG)xAx$8&b^Pm4ioJL-@l!+2vl!#dpE&XsNG9?%3$pigjbqlUaoy3nbKME_m"
    "XqXxU{aKiH#5DH<Hx)8;#X|aFhJUG8s;Nk;3#SVi1bUF~c2ob4%Ek1HScbkzdw?O$R@lnDf4Z7Rm-Ib$c|460S0!CMxt>Pu>S`gA"
    "nI9haM;<oT_2j}2R>$9Ck4Yz8rI}iEbHCG-aU7_we$Y8pvq*^_zwf+@rcoAkQW>V*R3*MQa-twgj=vf_9QKEDG?mUdu#<=G@mJo|"
    "b38Q){7`l0%Ad`%<3aE6T3+c_{BVv5vQefkv#zV0D3OG(<1h-<b#Ix-7(2bx)H)svhW+?*WVSBzEE>hqbqTz_7!KphYhn(ST*Xo9"
    "^E7GZJLjuW7R7+HvaMt`l{>?OgO2^zd$hmH1KcEvyPh8a5y#UYPj-&tOMGLomu1o7co1KLB7yIUuhgNMdc)BlyME}Z%i~Aay-;3U"
    "xqcc4a&_zl>T)Cl5Vz|CgXyuO2*aa~IX334x`ru^(^!Hfrz%@26^;y=4zcoeFNkK*71L;`A0PD%&4}>Fgb+PQV3N>a^{e5*;hvh}"
    "3qL$h>)V;h_;`2-G?tSL4tNq8E9CJ!x&R8-CYokpF^wNGHK#%3oY!cr2U}+FJg*?nfKbN7Gnh=I>*wk5BfAd++#!I|BS0@FPf|=2"
    "M?N8q_t29;c2#39Z-e>t>lGR~o_nPBu6qj=<^>SMVAaj*zwOc$1n(1Wz@*WY1?C8kL|+{46FB7zgcO-{X9OCEx-&THyK2_?N-1yO"
    "^EyTncCUMCrKZpwbrjdo@DOMSR0gQK#2U0{uYaT#T1>J8f(J#gIL_l(C5}v0m6&@Z2ZO8f$pIu|O#u5xR*D7;%%~Kyhlj*c^I>Iz"
    "z5R^|hW7nFFhO%%&-bn>k2LQ>8Y|Nbh}s6|{po=`l$B)<kC>CCLvq`|vV&nM`NJdLGkw=36>&^Iu6tPmv9ee_JbL)>NLKN}gq%U~"
    "7L(H-Bl^*WaN<d(Adx}72-D+4#Y$#7d!2!o>}r|m+xLfenE>wz{Nq>mNZdBnz;&t^+Jdnj4hgR7o+A@?gUdJhTJ0(6?X5}FfY!1T"
    "vYfLKm`gWW9y49U9v~4~1MYS9hMoOkr`JCKWBSlXSDGCAL~=uI{=Bxzpw9bWsUuYpMZ?lHG~p9;TulwGt2IsDLdzZ!!WVg_Tuao0"
    ">EZODd)-SjnWbMq#{H6v17JXl5fj9cq8H|iD#stKDJI(9no4wKI<HY_&>tKPAKGE=R6Q)nR^aWZN*(6NsZ6e{SoPPiI^5se-*?w_"
    "=A%*)28LrWiSP@AXw6(q+W)#X>ArX5Y;24sg#^iIljza5>cUn?qFEm=mg*6Y28RX9Y--|BGi%r2Ti5+qpa<rxp<C<w(%M}2KIKuS"
    "Dr6jPYQBT(9&~0Jg<DiigS9qnNlwIo^_skpR!j~nVsf}4CI@S%2Tw>iL)Kuq`^r7~QYpdy6F9IHDEIrD%xXqyU-7DL>PIyd33W49"
    "&iPf~rx-(?qqc>GXJrP6z%NLAX!MkMemqq$N9xMDGp)~m{flT7U>?f7eYv?oPky@E?pLvH<3aF>@vT)%%+3}04V0H{x8sHXVJt?8"
    "hllH)$HAt<L5sWoMcrp8Jx&<DqY|4|H{qpT6sxfICQIbCAI5psNmT&7-ys;_(aS1a#de1`iqD1%Wu%eGqGgXjv(EK(Ag3z0TKBWo"
    "O=EPv)j9e~VQKH6VN3F%x93*y++ZsDC64-s2j2eSwHHB5lN)rW^Uxita@GS4*pP*fUcQU!A8G?Es)m?n(5nl%rY`Mb><<-#>fSIb"
    "nGKQJD*-(6<Y0Pq-J|HUhE4sbS5Z5fC3;R2o%^bcSUmqyxg+9gZ7dS4w~iRET1t+X;)TDq5fk00B-g34Uol9;Ihv<8bz`#&b4w&s"
    "b3J(W{lfR?cj$k;AsmliEtKoaof4)af@$|^Equ}9XAuQc1xja%gFA|qG}8J8WBm;)!xqf-6YX>zYd)!Kh+!#rTVp*FD6x#!Y{*)G"
    "q3K(5#P^P@3)#_*WJh~49nI8R9m%!$<3O|M^}Uk^I?_LRppzmL*iY`A=pcA<0tF<TK&I)qMK)U?GHp#xq<uy~V@u2v<&9fk&7*~C"
    "Rns0P6i!ZhSb~0^Jdl$UykERaC};`awI69-GgYb*%CO+ssrkfj7vC?V<h(U`kDvADavJ4XYx0<W)xRNA2EbdBxB5f<TR%*R;#lu{"
    "^Qrzl6mo0w;_(mlr^K)bHd>RX`U8La03b5nDriE~+1hyN38YqF2s8n`C{DDEvhNThXzcK($>;y`|4$z1Ay|axH$M%n?%g|~gb%;M"
    "q_8uQ)@XsI6<QK6v^J^B4AnBbuY75uO;E$;kW!s>`rChrSNTkak@!X=Y5{#`HZ>ni-YcDpA_x~9d>#058mM|6s+Ir)r{KMlxZn@~"
    "R%56#%jK#I6-04Uo{LzYB3q1N8yw0&WKk68u@00Ckdp{X>`6SNoZQmS=HM8S&6SWd6*?>WD6>RiOK}YqCb(?fM%_~w<_zSGljx&z"
    "EHjpG2pMFpIy;{#C89hLOUu?8l?6IDHf>GL=$CTEbS0oabgm1qLKJ;URcSD>tf$fxUr}aK%aBI0kWLb%sd%0zcwMA^h;N4d!9xuy"
    "uUX?2icvTrm_*@h@-(2tgu$Lho>J!l_Hse1s3j>B9$9XjtsSHisJl=WBk4M35r1GAU$8zhnO11=ukrAKzkv)h=Q}t;GF7Qa=YAY3"
    "_fC@@?%zD=X&w`NVA(VVZq=P8eYCeW>Ey>a^A}3solHFH3s<hvZ^CIBkAy|$qes0*M_-p1D+o~idGEx;_#5(CmtZynM$T(rAS`WR"
    "^-OldaqDQmHR-Rz%>gp0Mok$=R{%;S2AvP=gxhD`d$@hpR{#wrDOun-@lJZzNgr*W^Y=<7Da0EZ1`G^Fzw4ZXo4{954E+QZOnQKX"
    "rI{e0mmx?&8p{gCymFk^Z#5BYKAgOt%M4N@+z9$^xS{XPpcEjN#_mDY!DS(#fvg9s4Shr^dri4h>ZiUoC1n8jz$)iGDCdfz#5VRe"
    "(eZRmQ+C9Z{7fiooy*sXhP1;p!ip)d2Dre5E8!8#%T%nQoHe}Ob%S-cg7Ew@hI6UJ=YRS4iZsY3b+i?_VF}&$HND>q-aEx{vPfeD"
    "P;NR`Dznxk%<<|RpCivp**F*jvLf|Ni~%K@VGz`w3O`1x^nV4wy%NBuWIw;rhEIhOD!duU*HP$aQ39fML>@y3h@r@-&5h~Qbs&EM"
    "{<=^Ll1>53nykbEhHSnDR^dZgsK{agi!i*+aNSXAYF_rxJM^4wqNA-3v^|*2&%~7T+gge?F<2mjQ##t0(jO=5Ql!&4^;PAC)bG%T"
    "nsU)_>iMWlN8ei5D-&oM=wV3|s8$nJ8eNOJCs=q3G!wWL9{A^f`8V+vpZq9KORw;T*Ftp(*WnF*YEm^il3U1hi`^-l!|y{EDkJg9"
    "S=Wq8x(;T9y_&-9OY+b%8BF2^@wO{8F!-y&$@!+@{513aDLew=Xptr0FBSn>AC6wC*vImMXi54tAzKGyPkN5jTg^=jBgCe@qZjH4"
    "IJG2lGpwwPW`M201_5@WMe6yxw}plz1t<ejFe^dJ!bgSra7E<NdI6VZXokf$=c@$$ZN;N2tV1*8&mt#h$SY84+Y95y%G!eIVl$N6"
    "B&7$(mtP{c-1FVs@g>m`o~2ykL1Gj>bWxfI8FUW56w7%8=tE#hNDpti@I#^dJwL#gm}udrsUj-@&2u}9FBKSe?r7zP9fzQFGl-94"
    "&am-@Q)jN+JYWhVGAD(GScHnHh9VRloO8UfFa`2V(+&#lLc-anK@tHC^NJ5e?<LWKDGRs(PI|5~XWk)ZfDsJH`-YrRh@IR4s3?tn"
    "7*Ic3Z6O!u6RdUZhy~E=6F6jsX1T%!oM^GgL&Ju=UDBCd*eCYu**Fp1=Fo0|vBXPB#8gW#F}?0H?`VX~WgLTF_2hS;3*uV{cFx+M"
    "8HV3_9_PpnzI;eWAy6F=V_y**8O@d@5ZDIn4xnTvHQNTyl4mCYVyZckX@wY*Vn3<77SdJdfcaENW*|{no`iRR<DEj77=X7ZHL`$s"
    "Z?l`HFq#TX09!**<OOySL0|EzECj@&+Vb(H&y|WHlrm-MjFmi3K~J)~93uJJrJNEeV+3D5#lcIt>V2_;c}G*(q@G_!OY%B(bZPbT"
    "3u1IlG!`6?DUf+c%x*SKIjS#E(i?6|#p!(Jr%uF*e}{rbG1zU!zEQFqPVydN?U|FZS^C%|sZx4wno6L(Vy%bsB;n{ZiJ%-oI-=Dw"
    "A#QY|WrzvLL(Luf5{fDUl>+~qRuhO4rqCC+@X!Wy6{iylI*YjJh@nfx@bjPlvbP09I5N(;PKP*f_e0}mvV#e85pckQpjO7vo8tE{"
    "BX|lW0s5q{OWB-Q3p>Ee88H^sPMEq3EZ}#wv|@~_?hX_`DR|9RKq@KNdikOWBNZ?838#O6T$3Vj)gs!W&!00}yZ~Flv*WNqQTBwG"
    "l_1rLB+?obV9e+d<qSLY_nbm?2k!bz1<_2?oS1=J9$vYfvZ(gNn@CLk88CT47?wKUqe6E>4DUqx{SweuEHcn5WIjU9E^guLg|A%)"
    "B5y|zuS69ja?8kolxk~lxR~QAq9;q~94cTouUII}aqLz|mX9xG<bx8L*U)2mvPCnV&HW@}&kd%;qxy!{7sPzrK$d9HH1b4`<qRCo"
    ")bpvLWpx0jsq$&yry7t%kzYX^4uo{XEQ(z6Ag0p&QdkZvk)V!jbT|`iF~E<>5rDSNeDYOD#WEx5*eJ0Xrb=9-Ng~CkTqYTX<syls"
    "OIir)V_2$9T;U&9^q2NN{Os<k|L;iCo+)P@MgU?}YWgSI9A(8<@CoNp3JZ#z#(4s}q#E-PMIM*N5i&zK(kckL)}AZoP6zy#Mw*$m"
    "UM9y7s;NlN>YSwvSIj6XW8a+EUYkfK$k{K=!SVP`tT@NRo>*v82zgM@p6bTHLEul`uClptDBh5^`<PbzV|>qJ;FW?6Pk(sT5$_b3"
    "up^==CA+ZoD1qx+jMRBiNnuo!yCDBe3!w|oVP#|IV)Wx2VS*$SWaLU&QJpEbV4QL++Z})ElPf3~01T5e%3NpS{nN+aiD7Rj9zWJ^"
    "JjjEay_r)5dq-1!!w3!h?RkLbFcd59B4r&z&0p}Fn29;fnZe7)X0tAN#PHo`kXpx>Q1*+#Fexzr_=Rd`7xaBrY9~&w8LP{&1&O>)"
    "C*<UZi_<0iPZ2&l{f@_f_w4OE4yF(cR;5T0H57$pfl1BVWChuTxx65?PSF}+n~;aWR6c~`8yl6k4mzSz1sBF;zd(g5(?KK8U}Ty&"
    "Z3Mqyv5=&fE<kBE%}_-qWoe*z^Xzeh+}_Dqs~4v|&%3Ss0!e&H@JcI9>}bN?lW(c_{W=QCTrQ%7Y|gh<dd=#!I(SiT@+i5u*Y6@e"
    "0)E(>Fd^8lLhul1OvB8l87Kl58wxC8?GBlks~~2wa9HJ0K-94@U~fGKd#Caj@5k1_w&C>wsgOyfzEvdH>NTz}%~+JhMO(CDKSX<1"
    "gols}7x`RsKW3P<qffO43^Dbp%FNXKq!TVFe{9I|XcvozxEzkOwt#J+u7J&TqMr*gb&de4Y8)^?WaJpf+0<sX0=C=+7{>&9hz<|#"
    "43@6i-Vv_btshr^MP8xmV`Iz7+H@-RuDRg&p30k~lE|KvwMT50%4Ejtk?>|6>2gZPcd5#g%;+&y52=M-ynrFh;Mp7FPssz)sn7;l"
    "S7%$uby~q$I5s{4r65_D;32{7*QV4^MEL3YDAVX~U5Sl|950*vfX}58U8wDlD$f20bqjXxL4{D{XOtX=-t4sGsVV0|1=Q+=&;eZ3"
    "`XecbjvgF^T@Lu^b-1o^ssnRucf|^0O)=E@#VD&A8(?pZG&w{2`ZpC97UYxSH&ADs9&WIRFCtdy9UCi={d4c^XYzv2-c>?dIye!C"
    "cTqOq;y07u<vSGFak?i;zHG76C*@+Nk>^YCgi0J>mC)akR^nRu-vQUJUzbb$I>H*_weq*&(bh`8F$I2K=egqlsR{tGb*hswk?>^l"
    "W%*+g;G6itEd_;q)hZjY`md0AQx7!g0G(K2@jAv(?M#9P%3?hwR>`{JFDR%|0<*}i<%hNd^k_?lp-fTf2o1tsmWv375Y(yCnP3eJ"
    "H9^eg+Ao|c_>@pWa~XIPS1ya9Wnuppq&xVlRiQ#COufslhl6cZInp{Njabt>J#l8LvRqP3$t(kykxd$Ka=~ny(*)e00{@t@sCIjV"
    "4>*lP>pSgoZ)+eQ<8KhpqgdEh%M0^ai)~4Z8+bylELH@?BuOit=CPorfQMg;Tz3x`9B7N-+QPz}Hh-{{)9Z#Q<B-0a!l?uguUG3k"
    "0>&Z&6dBt&N`{jBfxAzcWwm9k+0<LMb{6TnPcvdURgdXB&Wcdd_Y!W{vVvRo*Gq3qily{3oe~0);og(O3U4_qx{G3}N3;2)q5+vF"
    "$Ogg=CP5nbae9Yve8UN~<<Ot!kQM!C)>(NP5O^%P>@=jnYvQLW-QsSp*ZuHN&}l)A$rj_*fXl!-`_Wt}#2c02ecfIG%fB<!>5i1W"
    "^xgHU;a!z3X(CPTYQ>dW%b}%Sz7X6dSXiJ%X7+M1ZtXw9X7Iyy5Hhb#!~=4J{0L@EKQQ}gOb(P4aG0p|=)H)bO>MmR!XV6uXPFyV"
    "Q28L$Ca)5uZ*A-<I|SzuWJ73FY%lxQQ?K3HX%Q3jvtIlA&^cgy4mv*%qm>W|f}kNX_!;(XV;<LSU`~<>vgJZ`NmJMGhkrk;XVJD`"
    "b}LpbPUNi>RNac#jJp@qHEj{XeFAsE#wq#gZY2ZHp+f=N`&#DPVgh(^6sP9NH(%AzgxH*rw3JCALvp3QfXm*gPh2jPcK`C0w6^89"
    "%JCFBQKa#ubMkC5b#~6yn>Pf%88y#1V}=++hX?DzXWHWyl@^sjk(QuY(hBU&xVPdP%gkYhB-aT{`Ea<#dsd#QJVLp}s$6fM|6M&D"
    "rIRiuTUAW`l-#L6J8gTq%dgE{1CCnH<89`qJmMHC&9ZZ-yA8XH7B1Q9`gXSDATBHu&K;c$GJmyGU61q>vlDoNU0E1te?e(ysf&~~"
    "!@Sx0M|lvTE}72acaP6{qT)fCOs>PQ2FkVh^qSecA;PEr>ARZAk|%4e{9DW?H)UJX`2%sk%}S<A^2sVj(`+RDg3N@KtbbT;qUaR2"
    "TRu}<&lH>ksfGMolM~cAva+mB&4IQFQWPP>I(Zu|3^<ju;AEOieuq%<ZK6m7BQe<Th{H$yep9l51|ysgqF;sOY+dbV_td2%UZXMh"
    "_Xpz9K=d&S|DT>g{yzWtFYwem;?Z%xkI#dL$B>q%&(Eq{NgW!Sc`|xR0!b&3Cch^PQPb54pM(N3KIK07-uk`-ZpRYb**A{@*wAt7"
    "*Agf?g)mVU^8-DLnT!q)2t`JHeKxA&f^76v%S>(lsLlNmbN@=;o3QHP_r?mw=J0$c`qY-0j-Ft6#98@TKjz5;^U!`-YiHc}wy76z"
    "ZOCa+GFCxa`TBw0(fX#J<e+R;-|m#3l^Z5cW6(bbC5H#+n|s2yc#dxm`pw_s`TdPA-b7TM2RJJ%f7>o~nvcDDW7zF+xRQ(%D8h|g"
    "qZ&8h64ofin<Xo*i&1uN?nB3aOGLC&m5XjP*R|^X-*otn(yItdR7lHL-0eafqjSyD_&qs8gmTVXpn#es-@J&Rn<81*DcBKG<TgKl"
    "2g!dx9JF1vRdic%=H=(bFXe$5tI|M4RcWD0t;f2l%zo=Q(sZ<uWhOdAp-ybt4mDdm)Lj4uTH8z5+zqXRvnb7O)$|obkJ(i6b8+!h"
    "&r&%9Q^}|{VqhZ}PpSzJY_2iwYV*29u8MlUGOFh49vSNV@-yZe#P%RT5G?~;aZj+tFKQ#_LSyJtQ(zthU9R+6FMnH7&{Sj}6!qA@"
    "{g=?09kBzIFaGwQ!(DoI#FhYp(`dA)>xJ2#T6awUqHU}sF@wnBS4VSN*;hctB+d?16GN1XyHMRYfT`7mWn09l-HkKi!%A!Ib_+>e"
    "#wqzxi`<#h@3O1rcBlMt98>6hdvL;OXnn$I8)AR_=LbK2UpaLZC5B<>+2M`YH0fa7D`*-LsE>*d^J;gQl9|vWAXN$!Q4g4D9*u2l"
    "lj-@_QyE%tr`UHYS%68gpXcF>(_YN=CWrKoMb(=~P&>8ufjvJ<zulTlG6^ExP{Zk=$Sb-rsA7=^u5JMXzZA(=c+QIZJ4pQ+&y4e*"
    "q^#XY_wnft5b8pzH)YWna~SEaV8gyM^_30<Rp4z#ZnwJ2)ut?}9hcpH9pYFjtwbwUPK^okt*DN|uIV}A1998Zwq;6FH*o4)Yp5Wf"
    "-0cyj+$F&(D9ZS=Cw)56B3`N_;&W>WC2ptrOgGvBZ+VdAiP};>DtAdr)MOT@sZ%#YHE;CSxzU4<^I1-952c0Djp?SQ4w9bDK@0j!"
    "Tn5#LD06k|R$f7HjIClHsyQ_e|7Wj54l?b;qizb_Po*=Pq|6;=1nS$4LJx6F=;(fG@G@m#ZB>wkOzN(`ZXVy7#k}1R25KgQ|Djmz"
    "70q25$G5usn!0_cx%?YGh5~D^4dr~;ket{X(&XmFwQi-dL5<IWa?T;=#;r7k67s1Gzz5~2k;QO<69oY$m8m!jH)O>%89F>k4eUKA"
    "Gjho2m6Rj#O5dH4UhXPq*3GGTEQMkUn0>Ub##(|>2ykJU|G8+CEmdHf(y)p-Q^_r#ermf{F<N(>*rY|JsmAvE7!GLYuIWIfbBj#X"
    "hu{^c(4W|D{2Q=*ru5OU;nstKg{aTS@|ylGKLmY!H#a_AedD#H0=QZ&Z6?9ARj;KPOb1=ja%eLvJ@J^1ErryuqWCD5IUz@lRdCx`"
    "y|B0#zd_%3MOK{3M%+nb4@8h$)8=kP$oB<%4(}Xccf_6JYv4xrr2AYWq5`2xj>XfL&%00+J^N3*rcw~87+Xj_uGJ}fl)Tw^O}u`8"
    "dUj*B=0smtaf_=<gBtQ1`W}FK;}Q2b-EbQ~^U>QI4u?;ZNfX-E>P_WIWgV86N3-s5OTe~!1sZP;XjrpsDB4)GJQKKf_EI(uT0g?r"
    "JgStYtvj;G_Kgkw1MfVL^(!DwVc+xgSdiOb9rh5w%3#y4Sz~}E;X5SZ``iEH?i<QC^oNIHi@5bfxff%}%!Kue2MZfQelsgN`cMeC"
    "oY0>Yplx)xWwIjfleIJ4MxyF&ESsQ~$u9EeiI$A_#vgCAR@}T^9%LhP<)(!!HRLAr{O2w1I*qfn+8z8!zE*T{kB)O?g6w=cwhg_#"
    "PdNf9-6<9&(6l>kzIvv;JG$rPq3+y(CCt>$?iK8sn2&dYNJmS(xlHGO`cs=(p}pHn190ljV0YwuJHIFvfNS(TV3Y7<^}V|@-`$;$"
    "+x*6ex6*@bJeSUV=VCm$=rLTcpbvXlG@Au#ryYgu&P5L}j>mX+v~AutUo3)MlrvDcbU`z~B?UatFK)E#0UPiH&LX-|X7~CYT<Pa@"
    "=7-*ZkxF*j1eHEx(C#qgyCZ{u(Y>v!)5RTFJPI8;?J?fj9Z$Ysrv<Efr}u86PM9z7u0@&(#uKJXIKHof9$EcVWxcTDkNcf$jL)oH"
    "E@ZGnd%E)P-ydNd<-DGnD`tJ7mp>VYyAGA3i}Bg+b!QJK!hSU8aG@z3|MXMsQrbl6K6grLt=+i64aiEL385we(?3L)tkMZ=x;r)2"
    "o&>j^m{UkPAEFN>w>qs?GEXEzdOG@-;P2lSXF;`jq!P*FAf}Uz#gS2Z?M3TD=cm?LF=27p2OS1clsCvz9qLg8l9?tuYCWNhVL&Oj"
    "R9=v0X1#UV4b1O39y~z+5%P8l6aCDX=#KqToFyu!qvbT}3Ge19Uyl-Fpbzoqh(Ln;f;ydQ7noqrA)h&4P`QhGbE0K&RY7?oo!jte"
    "Ti~xy3Zkfwzh0Vir^ZBe#B1gHjuhX4k7FABwDsY`=pM1nC-BLr5Of63%O8xOe;R9g|MbcKFyfCju4#Y%^IzNdKmFAIa33H4Z+pbY"
    "qiaJx{WQRv6u+-M9)1|f3%T}i@5A*yI`LeSp)2ff=aYY5Z>0w)XW6_v*!{ZpU}W}vJ)(m^jT3Bt#e5iTh{|nmb{@jnDug4wa7Z$0"
    "1|O(?YcEu&T%N!^SLS{N&bkl<ivx2V@#8<6v`eR2V(%2Ek!{t>#xOLWIhkYX?cm~7%pHi7N+iQ|EDkASv~OgQxv}ndU=QV$KXe$)"
    "HQiH1rHUdI+Uk3A)R@lV#rh~NXxybUoNjTJpnk^M9+qm_*gmJSsvFxZb70lqP=2RK&G7kvIiDe3v0PS4%eF*ZTz}A^mItB;x5Lp{"
    "de|M4)v+;2<z57PEU3p)!rk3HpCtO_+3Qzh5V{AzcXrZ_4>tM3W`oTyul#S@?c+AAdHdS5WccG29$&X6zr0EzGuMTY{=;tXW8{ZB"
    "?V80U9y{Ifcdtz2cxC-RP|63hTsS}ZAM{iWCwYni0~*kfBP<3C&48QRFNi(!l&Z^qapZ=4pg)W>ei{rFo>vUjPS*JdbY)vC{KxUw"
    "--S8WvsnpNWU;&*=nrbQ%nI}7|6)9*fZ3yyM!OnW_cuow=|0^l#gsHA$!UYdcx%KKAJ^_f(XlCY{&BjmcGCbc-{*h*_k-crR`{%a"
    "V^(gk1!s^p68QC#`zDIr?{`h-w>_E941Nfbq{brYGnPF6nr5%SP(3!!sW^RH-kdO@wFX0b@SYZUbo4bP0J-*1oT=wEUQ%<oc$_Cu"
    "BI|3^kFyKtM<A6FZFJIuF5%B%b$RytdxNh{6l;g;$zP}>fu0dhWM1Otw05YxdPH9ZF4siL6X-PiJ042tS#W;MXpvNk->JkU?LjKV"
    "{L*bM8rg|HB~JawaogOTPi^gt5Wca=G-t9ZSgxsppW5K`cBgGIf{z3Me$hJZ4_Z$+U!o@*(i0Br3Fj_K;{A@Zd&P$^D*Gai>gh}A"
    "cb4OcGamCs|MaIN)WLY{?DEEzw5c0g#EWd+FRzwbk=R~wdZ1O$UXyBB7FxxGqV#Bw9u@b-&`edZmUmMl*>)9D3cf=yLYXY@q)eP$"
    "jmU;CwElR%!|1!&FSmIE(X`>3NAh<}aygz{Zh`u8JkF|NQ3D3$BCE_L$CJA2wR2w<AYc5`{SyAgE>?OK(SPgWG$Yfx(^g^k$J6$1"
    "B`BaS8&arLgm9y>b(eeNz9nx#=dBwKqj5$)G&yaG6DY42rB>ha(U?x*D3}ELCHG!aNz~NFIj3GNjvFW9{XC*-VrnwDuA<HSo~t@k"
    "_Tq~{BYo@1=4};DqFf!C>ske=ZaUXY=Mmw7m@a#xW<uRuz|G7&AQbA7%t~>87B8*L1%#$=&?fYC!Ac*!WDk&EGwp75&!t)<HzgPg"
    "D|I>BHV1aZXvu~YTBkT?UmW_WR`1sO@Xh3a*o`PLZVVh<r@*DOZ&~+(U|RFTV02gqbA`q>xl!KL<ZVo+bKUc*H|lApi@54}Fy0zM"
    ")AtZaJ*=Yn=m9G?Z%w&zhRdj6Xd|!YgK-v(9+o<8LqC}<ZPg~3oV}s$nQ{Bck7sAUebe48zM_Njq22%1sQ(&EfY3d<b7#8nGhRXU"
    "C?vvb&y*+gAVZuIo%c93)iar?ahtD>ZIAfvn)vUuHGq)*TIlxN^qz2`<MUtt(!RFR%&in8&J;ISu1llLKZnVDi-KCLNU-Ot@~V@y"
    ">o+xrPc;)z_F3P3RGX3yjp?hARIeV`Q-xbVQ)myNQrqvC&P@G`9ELgHYY99;MyGVE4{@tOTB^^j*a}+NT~A(&j%R48{bH#n%_oq}"
    "S!HtGC{o{Yh}m30LhEB6)Ys!kI%A_9l(J}w6%UFPb$?QM$xIpBlf-QaY>Im?7Pa1WAm<Wu@acPd&FM$5U=-@iMR_8qwuP6zRyo`_"
    "V(3~F%*_#trqdV2u?v0X!ZYnHwAN{HW$a$DO#Mi_;V0MyC8_XB>(Z%s-3?5sAPPF!!{_^(DV;&LBXX#$dlE_}fx=+My-8#6fHvnQ"
    "&DdS@yP`h$3G0veOPr%vyE~<G6yM|=#YIeJoS}D=t^rH=POyG!;D#1*ApTWvLMM*bH3D7T(jL);&pP!BO-FY<V@LGg$h!C6%8!z)"
))
WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
READ_SIZE = 262144
COALESCE_SIZE = 131072
HIGH_WATER = 1048576

tunnel_host = [""]
pushed = [False]
name_cache = [None]


def tune(writer):
    try:
        sock = writer.get_extra_info("socket")
        if sock is not None:
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, READ_SIZE)
            sock.setsockopt(socket.SO_SOCKET, socket.SO_SNDBUF, READ_SIZE)
        writer.transport.set_write_buffer_limits(high=HIGH_WATER, low=262144)
    except Exception:
        pass


def frame_header(length, opcode=2):
    if length < 126:
        return bytes([0x80 | opcode, length])
    if length < 65536:
        return bytes([0x80 | opcode, 126]) + struct.pack(">H", length)
    return bytes([0x80 | opcode, 127]) + struct.pack(">Q", length)


async def ws_write(writer, data, opcode=2):
    writer.write(frame_header(len(data), opcode) + data)
    if writer.transport.get_write_buffer_size() > HIGH_WATER:
        await writer.drain()


async def ws_read(reader):
    """Return (opcode, payload) for one complete message."""
    payload = b""
    message_opcode = 2
    while True:
        head = await reader.readexactly(2)
        fin = head[0] >> 7
        opcode = head[0] & 0x0F
        masked = head[1] >> 7
        length = head[1] & 0x7F
        if length == 126:
            length = struct.unpack(">H", await reader.readexactly(2))[0]
        elif length == 127:
            length = struct.unpack(">Q", await reader.readexactly(8))[0]
        if length > 2097152 or len(payload) + length > 2097152:
            raise ValueError("frame too large")
        mask = await reader.readexactly(4) if masked else b"\0\0\0\0"
        data = await reader.readexactly(length) if length else b""
        if masked and length:
            repeated = (mask * ((length // 4) + 1))[:length]
            data = (int.from_bytes(data, "big")
                    ^ int.from_bytes(repeated, "big")).to_bytes(length, "big")
        if opcode in (1, 2):
            message_opcode = opcode
            payload = data
        elif opcode == 0:
            payload += data
        else:
            return opcode, data
        if fin:
            return message_opcode, payload


class UdpRelay(asyncio.DatagramProtocol):
    def __init__(self, writer):
        self.writer = writer

    def datagram_received(self, data, addr):
        asyncio.ensure_future(
            ws_write(self.writer, struct.pack(">H", len(data)) + data))


async def handle_ws(reader, writer, early_data=b""):
    tune(writer)
    upstream_writer = None
    udp_transport = None
    pump_task = None
    try:
        buffer = early_data
        header_done = False
        command = 1
        target = None
        while True:
            if header_done:
                if command == 1:
                    if buffer:
                        upstream_writer.write(buffer)
                        buffer = b""
                        if upstream_writer.transport.get_write_buffer_size() > HIGH_WATER:
                            await upstream_writer.drain()
                else:
                    while len(buffer) >= 2:
                        size = struct.unpack(">H", buffer[:2])[0]
                        if len(buffer) < 2 + size:
                            break
                        udp_transport.sendto(buffer[2:2 + size], target)
                        buffer = buffer[2 + size:]
                opcode, data = await asyncio.wait_for(ws_read(reader), 600)
                if opcode == 8:
                    break
                if opcode == 9:
                    await ws_write(writer, data, 10)
                    continue
                if opcode == 10:
                    continue
                buffer += data
                continue

            # Parse VLESS header, waiting for more frames if fragmented.
            if len(buffer) < 18:
                opcode, data = await asyncio.wait_for(ws_read(reader), 60)
                if opcode == 8:
                    return
                buffer += data
                continue
            if not UUID_BYTES or buffer[1:17] != UUID_BYTES:
                return
            header_len = 18 + buffer[17]
            if len(buffer) < header_len + 4:
                opcode, data = await asyncio.wait_for(ws_read(reader), 60)
                if opcode == 8:
                    return
                buffer += data
                continue
            command = buffer[header_len]
            port = struct.unpack(">H", buffer[header_len + 1:header_len + 3])[0]
            addr_type = buffer[header_len + 3]
            offset = header_len + 4
            if addr_type == 1:
                if len(buffer) < offset + 4:
                    opcode, data = await asyncio.wait_for(ws_read(reader), 60)
                    buffer += data
                    continue
                host = ".".join(str(x) for x in buffer[offset:offset + 4])
                offset += 4
            elif addr_type == 2:
                if len(buffer) < offset + 1:
                    opcode, data = await asyncio.wait_for(ws_read(reader), 60)
                    buffer += data
                    continue
                size = buffer[offset]
                if len(buffer) < offset + 1 + size:
                    opcode, data = await asyncio.wait_for(ws_read(reader), 60)
                    buffer += data
                    continue
                host = buffer[offset + 1:offset + 1 + size].decode()
                offset += 1 + size
            elif addr_type == 3:
                if len(buffer) < offset + 16:
                    opcode, data = await asyncio.wait_for(ws_read(reader), 60)
                    buffer += data
                    continue
                host = ":".join(
                    format(struct.unpack(">H", buffer[offset + i:offset + i + 2])[0], "x")
                    for i in range(0, 16, 2))
                offset += 16
            else:
                return
            version = buffer[0]
            buffer = buffer[offset:]
            await ws_write(writer, bytes([version, 0]))
            target = (host, port)
            if command == 1:
                upstream_reader, upstream_writer = await asyncio.open_connection(host, port)
                tune(upstream_writer)

                async def pump():
                    try:
                        while True:
                            data = await upstream_reader.read(READ_SIZE)
                            if not data:
                                break
                            await ws_write(writer, data)
                    except Exception:
                        pass
                    try:
                        writer.close()
                    except Exception:
                        pass

                pump_task = asyncio.ensure_future(pump())
            elif command == 2:
                loop = asyncio.get_running_loop()
                udp_transport, _ = await loop.create_datagram_endpoint(
                    lambda: UdpRelay(writer), remote_addr=target)
            else:
                return
            header_done = True
    except Exception:
        pass
    finally:
        if pump_task:
            pump_task.cancel()
        try:
            if upstream_writer:
                upstream_writer.close()
            if udp_transport:
                udp_transport.close()
            writer.close()
        except Exception:
            pass


def node_name():
    if ENV.get("NAME"):
        return ENV["NAME"]
    if name_cache[0]:
        return name_cache[0]
    try:
        data = json.loads(urllib.request.urlopen(
            "http://ip-api.com/json?fields=country,city,org", timeout=5).read())
        org = data.get("org", "")
        if org.startswith("AS"):
            org = org.split(" ", 1)[-1]
        name_cache[0] = "-".join(
            x for x in [data.get("country", ""), data.get("city", ""),
                        org or "Thunder"] if x) or "Thunder"
    except Exception:
        name_cache[0] = "Thunder"
    return name_cache[0]


def make_link(host):
    address = "saas.sin.fan" if tunnel_host[0] else host
    target_host = tunnel_host[0] or host
    return (f"vless://{UUID_TEXT}@{address}:443?encryption=none&security=tls"
            f"&type=ws&host={target_host}&path={quote(WS_PATH + '?ed=2560', safe='')}"
            f"&sni={target_host}&fp=firefox#{quote(node_name())}")


def push_telegram(host=""):
    token = ENV.get("BOT_TOKEN")
    chat_id = ENV.get("CHAT_ID")
    target_host = host or tunnel_host[0] or ENV.get("DOMAIN", "")
    if not token or not chat_id or not target_host or not UUID_BYTES or pushed[0]:
        return
    pushed[0] = True
    try:
        request = urllib.request.Request(
            f"https://api.telegram.org/bot{token}/sendMessage",
            data=json.dumps({"chat_id": chat_id,
                             "text": make_link(target_host)}).encode(),
            headers={"content-type": "application/json"}, method="POST")
        urllib.request.urlopen(request, timeout=15).read()
        print("[app] push ok", flush=True)
    except Exception as exc:
        print("[app] push fail", type(exc).__name__, flush=True)


async def handle_http(reader, writer):
    try:
        raw = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 10)
        text = raw.decode("latin1")
        parts = text.split("\r\n")[0].split(" ")
        path = parts[1].split("?")[0] if len(parts) > 1 else "/"
        headers = {}
        for line in text.split("\r\n")[1:]:
            if ":" in line:
                key, value = line.split(":", 1)
                headers[key.strip().lower()] = value.strip()
        if headers.get("upgrade", "").lower() == "websocket" and path == WS_PATH:
            accept = base64.b64encode(hashlib.sha1(
                (headers["sec-websocket-key"] + WS_GUID).encode()).digest()).decode()
            early = b""
            protocol = headers.get("sec-websocket-protocol", "")
            if protocol:
                try:
                    early = base64.urlsafe_b64decode(
                        protocol + "=" * (-len(protocol) % 4))
                except Exception:
                    early = b""
            response = ("HTTP/1.1 101 Switching Protocols\r\n"
                        "Upgrade: websocket\r\nConnection: Upgrade\r\n"
                        f"Sec-WebSocket-Accept: {accept}\r\n")
            if protocol:
                response += f"Sec-WebSocket-Protocol: {protocol}\r\n"
            writer.write((response + "\r\n").encode())
            await writer.drain()
            await handle_ws(reader, writer, early)
            return
        if path == "/sea" and UUID_BYTES:
            host = headers.get("host", "").split(":")[0]
            body = base64.b64encode(make_link(host).encode())
            writer.write(b"HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\n"
                         b"Content-Length: " + str(len(body)).encode()
                         + b"\r\nConnection: close\r\n\r\n" + body)
        elif path == "/":
            writer.write(b"HTTP/1.1 200 OK\r\nContent-Type: text/html; charset=utf-8\r\n"
                         b"Content-Length: " + str(len(PAGE)).encode()
                         + b"\r\nConnection: close\r\n\r\n" + PAGE)
        else:
            writer.write(b"HTTP/1.1 404 Not Found\r\nContent-Type: text/plain\r\n"
                         b"Content-Length: 9\r\nConnection: close\r\n\r\nNot Found")
        await writer.drain()
    except Exception:
        pass
    finally:
        try:
            writer.close()
        except Exception:
            pass


def run_tunnel():
    if ENV.get("TUNNEL", "1") == "0":
        return
    try:
        arm = platform.machine().lower() in ("arm", "arm64", "aarch64")
        primary = "https://arm64.oooen.com/bot" if arm else "https://amd64.oooen.com/bot"
        backup = "https://arm64.ssss.nyc.mn/bot" if arm else "https://amd64.ssss.nyc.mn/bot"
        binary = "/tmp/cf"
        if not os.path.exists(binary) or os.path.getsize(binary) < 1000000:
            last_error = None
            for attempt in range(6):
                for url in (primary, backup):
                    try:
                        request = urllib.request.Request(
                            url, headers={"User-Agent": "Mozilla/5.0"})
                        with urllib.request.urlopen(request, timeout=180) as resp, \
                                open(binary + ".download", "wb") as out:
                            while True:
                                chunk = resp.read(262144)
                                if not chunk:
                                    break
                                out.write(chunk)
                        os.replace(binary + ".download", binary)
                        last_error = None
                        break
                    except Exception as exc:
                        last_error = exc
                        print("[app] edge download fail", url,
                              type(exc).__name__,
                              getattr(exc, "code", ""), flush=True)
                if last_error is None:
                    break
                time.sleep(10)
            if last_error is not None:
                raise last_error
            os.chmod(binary, 0o755)
        edge_host = ENV.get("EDGE_HOST") or ENV.get("ARGO_DOMAIN")
        edge_key = ENV.get("EDGE_KEY") or ENV.get("ARGO_AUTH")
        protocol = (ENV.get("PROTOCOL") or ENV.get("TUNNEL_TRANSPORT_PROTOCOL") or "http2").strip().lower()
        if protocol not in ("http2", "quic", "auto"):
            protocol = "http2"
        print("[app] edge protocol", protocol, flush=True)
        while True:
            tunnel_host[0] = edge_host or ""
            if edge_host and edge_key:
                command = [binary, "tunnel", "--edge-ip-version", "auto",
                           "--no-autoupdate", "--protocol", protocol,
                           "run", "--token", edge_key]
                threading.Timer(5, push_telegram).start()
            else:
                command = [binary, "tunnel", "--edge-ip-version", "auto",
                           "--no-autoupdate", "--protocol", protocol,
                           "--url", f"http://127.0.0.1:{PORT}"]
            process = subprocess.Popen(command, stdout=subprocess.PIPE,
                                       stderr=subprocess.STDOUT, text=True)
            for line in process.stdout:
                match = re.search(r"https://([a-z0-9-]+\.trycloudflare\.com)", line)
                if match and not tunnel_host[0]:
                    tunnel_host[0] = match.group(1)
                    print("[app] edge ok", flush=True)
                    threading.Timer(5, push_telegram).start()
            print("[app] edge retry", flush=True)
            time.sleep(10)
    except Exception as exc:
        print("[app] edge fail", type(exc).__name__, flush=True)


async def main():
    server = await asyncio.start_server(handle_http, "0.0.0.0", PORT)
    print("[app] ready", PORT, flush=True)
    threading.Thread(target=run_tunnel, daemon=True).start()
    threading.Timer(int(ENV.get("PUSH_DELAY", "120")), push_telegram).start()
    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    asyncio.run(main())
