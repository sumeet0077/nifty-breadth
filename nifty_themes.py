# /Users/sumeetdas/Projects/nifty-breadth/nifty_themes.py
# Auto-synced canonical 74-theme equity roster matching nse-industry-insights/industry_themes.py

import os
import sys


def load_terminal_symbol_map():
    """Load the official NSE terminal symbol map from nse-industry-insights."""
    candidates = [
        "/home/ubuntu/nse-industry-insights/scripts",
        "/Users/sumeetdas/Projects/nse-industry-insights/scripts",
        os.path.abspath(
            os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "nse-industry-insights", "scripts")
        ),
    ]
    for scripts_dir in candidates:
        if os.path.isfile(os.path.join(scripts_dir, "symbol_change_util.py")):
            if scripts_dir not in sys.path:
                sys.path.append(scripts_dir)
            try:
                from symbol_change_util import get_terminal_symbol_map
                return dict(get_terminal_symbol_map())
            except Exception as err:
                print(f"Notice: Dynamic symbol change mapping skipped ({err})")
                return {}
    return {}


# Internal canonical column names retained for historical stitched series (e.g. stitched_ltm_history.csv)
_LEGACY_COLUMN_OVERRIDES = {
    "LTI": "LTIM",
    "LTM": "LTIM",
}


def resolve_master_column(ticker: str, tmap: dict) -> str:
    """Map an active ticker symbol to its column name in master_data."""
    clean = ticker[:-3] if ticker.endswith(".NS") else ticker
    clean = _LEGACY_COLUMN_OVERRIDES.get(clean, tmap.get(clean, clean))
    return f"{clean}.NS" if ticker.endswith(".NS") else clean


THEMES = {
    # 1
    "Copper": [
        "ADANIENT.NS", "BHAGYANGR.NS", "HINDALCO.NS", "HINDCOPPER.NS", "PRECWIRE.NS"
    ],
    # 2
    "Defence & Aerospace": [
        "ASTRAMICRO.NS", "BDL.NS", "BEL.NS", "COCHINSHIP.NS", "DATAPATTNS.NS", "DCXINDIA.NS",
        "GRSE.NS", "HAL.NS", "IDEAFORGE.NS", "KRISHNADEF.NS", "MAZDOCK.NS", "MTARTECH.NS",
        "PARAS.NS", "SOLARINDS.NS", "ZENTEC.NS"
    ],
    # 3
    "Railways & Infrastructure": [
        "BEML.NS", "CONCOR.NS", "IRCON.NS", "IRCTC.NS", "IRFC.NS", "JWL.NS",
        "RAILTEL.NS", "RITES.NS", "RVNL.NS", "TEXRAIL.NS", "TITAGARH.NS"
    ],
    # 4
    "Power T&D": [
        "ADANIENSOL.NS", "APARINDS.NS", "CGPOWER.NS", "ENRIN.NS", "GENUSPOWER.NS", "GVT&D.NS",
        "KEC.NS", "KPIL.NS", "POWERGRID.NS", "POWERINDIA.NS", "QPOWER.NS", "SCHNEIDER.NS",
        "SIEMENS.NS", "SKIPPER.NS", "TRANSRAILL.NS", "VOLTAMP.NS"
    ],
    # 5
    "Life Insurance": [
        "HDFCLIFE.NS", "ICICILIFE.NS", "LICI.NS", "MFSL.NS", "SBILIFE.NS"
    ],
    # 6
    "General Insurance": [
        "GICRE.NS", "GODIGIT.NS", "ICICIGI.NS", "MEDIASSIST.NS", "NIACL.NS", "NIVABUPA.NS",
        "STARHEALTH.NS"
    ],
    # 7
    "Private Banking": [
        "AUBANK.NS", "AXISBANK.NS", "BANDHANBNK.NS", "FEDERALBNK.NS", "HDFCBANK.NS", "ICICIBANK.NS",
        "IDFCFIRSTB.NS", "INDUSINDBK.NS", "J&KBANK.NS", "KARURVYSYA.NS", "KOTAKBANK.NS", "RBLBANK.NS",
        "YESBANK.NS"
    ],
    # 8
    "PSU Banking": [
        "BANKBARODA.NS", "BANKINDIA.NS", "CANBK.NS", "CENTRALBK.NS", "INDIANB.NS", "IOB.NS",
        "MAHABANK.NS", "PNB.NS", "PSB.NS", "SBIN.NS", "UCOBANK.NS", "UNIONBANK.NS"
    ],
    # 9
    "Housing Finance": [
        "AADHARHFC.NS", "AAVAS.NS", "APTUS.NS", "BAJAJHFL.NS", "CANFINHOME.NS", "HOMEFIRST.NS",
        "HUDCO.NS", "INDIASHLTR.NS", "LICHSGFIN.NS", "PNBHOUSING.NS", "REPCOHOME.NS", "SAMMAANCAP.NS"
    ],
    # 10
    "NBFC": [
        "BAJAJFINSV.NS", "BAJFINANCE.NS", "CGCL.NS", "CHOLAFIN.NS", "CREDITACC.NS", "IFCI.NS",
        "LICHSGFIN.NS", "M&MFIN.NS", "MANAPPURAM.NS", "MUTHOOTFIN.NS", "PFC.NS", "PIRAMALFIN.NS",
        "POONAWALLA.NS", "RECLTD.NS", "SHRIRAMFIN.NS", "SUNDARMFIN.NS", "TATACAP.NS"
    ],
    # 11
    "Retail & E-Commerce": [
        "ABFRL.NS", "DMART.NS", "EMIL.NS", "ETERNAL.NS", "MEESHO.NS", "METROBRAND.NS",
        "NYKAA.NS", "RELIANCE.NS", "SWIGGY.NS", "TRENT.NS"
    ],
    # 12
    "Asset Management": [
        "ABSLAMC.NS", "HDFCAMC.NS", "ICICIAMC.NS", "NAM-INDIA.NS", "UTIAMC.NS"
    ],
    # 13
    "Wealth Management": [
        "360ONE.NS", "ANANDRATHI.NS", "NUVAMA.NS", "PRUDENT.NS"
    ],
    # 14
    "Capital Market": [
        "5PAISA.NS", "ANGELONE.NS", "BSE.NS", "CAMS.NS", "CDSL.NS", "GEOJITFSL.NS",
        "IEX.NS", "IIFLCAPS.NS", "KFINTECH.NS", "MCX.NS", "MOTILALOFS.NS"
    ],
    # 15
    "Capital Goods": [
        "ABB.NS", "AIAENG.NS", "APARINDS.NS", "BEL.NS", "BHEL.NS", "CARBORUNIV.NS",
        "CGPOWER.NS", "CUMMINSIND.NS", "ELGIEQUIP.NS", "GENUSPOWER.NS", "GRINDWELL.NS", "HONAUT.NS",
        "ISGEC.NS", "JYOTICNC.NS", "KIRLOSENG.NS", "LT.NS", "PTCIL.NS", "SCHAEFFLER.NS",
        "SIEMENS.NS", "SKFINDIA.NS", "TDPOWERSYS.NS", "THERMAX.NS", "TIMKEN.NS", "TRITURBINE.NS"
    ],
    # 16
    "Personal Care & Wellness": [
        "BAJAJCON.NS", "CUPID.NS", "EMAMILTD.NS", "GILLETTE.NS", "JHS.NS", "PGHH.NS",
        "ZYDUSWELL.NS"
    ],
    # 17
    "Alcohols & Breweries": [
        "ASALCBR.NS", "GLOBUSSPR.NS", "PICCADIL.NS", "RADICO.NS", "SDBL.NS", "SULA.NS",
        "TI.NS", "UBL.NS", "UNITDSPR.NS"
    ],
    # 18
    "Oil & Gas Downstream": [
        "BPCL.NS", "CASTROLIND.NS", "CONFIPET.NS", "HINDPETRO.NS", "IOC.NS", "MRPL.NS"
    ],
    # 19
    "Oil & Gas Upstream": [
        "OIL.NS", "ONGC.NS", "RELIANCE.NS", "VOGL.NS"
    ],
    # 20
    "Cement": [
        "ACC.NS", "AMBUJACEM.NS", "DALBHARAT.NS", "GRASIM.NS", "JKCEMENT.NS", "RAMCOCEM.NS",
        "SHREECEM.NS", "ULTRACEMCO.NS"
    ],
    # 21
    "Solar Manufacturing": [
        "BORORENEW.NS", "EMMVEE.NS", "INA.NS", "PREMIERENE.NS", "UTLSOLAR.NS", "VIKRAMSOLR.NS",
        "WAAREEENER.NS", "WEBELSOLAR.NS"
    ],
    # 22
    "Semiconductors & EMS": [
        "AMBER.NS", "AVALON.NS", "BEL.NS", "CGPOWER.NS", "CYIENT.NS", "CYIENTDLM.NS",
        "DIXON.NS", "ELIN.NS", "KAYNES.NS", "LTTS.NS", "MOSCHIP.NS", "PGEL.NS",
        "SYRMA.NS", "TATAELXSI.NS"
    ],
    # 23
    "Infrastructure & EPC": [
        "ADANIPORTS.NS", "GMRAIRPORT.NS", "IRB.NS", "JSWINFRA.NS", "KEC.NS", "KNRCON.NS",
        "LT.NS", "NCC.NS", "PNCINFRA.NS", "PSPPROJECT.NS"
    ],
    # 24
    "Fintech": [
        "ALGOQUANT.NS", "CAMS.NS", "CDSL.NS", "FSL.NS", "JIOFIN.NS", "PAYTM.NS",
        "POLICYBZR.NS", "SBICARD.NS"
    ],
    # 25
    "EV Ecosystem": [
        "ARE&M.NS", "ATHERENERG.NS", "BAJAJ-AUTO.NS", "EXICOM.NS", "EXIDEIND.NS", "HEROMOTOCO.NS",
        "JBMA.NS", "MOTHERSON.NS", "OLAELEC.NS", "OLECTRA.NS", "SONACOMS.NS", "TMCV.NS",
        "TMPV.NS", "TVSMOTOR.NS"
    ],
    # 26
    "Renewable Energy Generation": [
        "ADANIGREEN.NS", "INOXWIND.NS", "JSWENERGY.NS", "NHPC.NS", "NTPC.NS", "NTPCGREEN.NS",
        "SJVN.NS", "SUZLON.NS", "TATAPOWER.NS", "WAAREERTL.NS"
    ],
    # 27
    "Green Hydrogen": [
        "ADANIGREEN.NS", "GAIL.NS", "JSWENERGY.NS", "NTPC.NS", "TATAPOWER.NS"
    ],
    # 28
    "Data Centre and AI": [
        "ANANTRAJ.NS", "AURIONPRO.NS", "E2E.NS", "NETWEB.NS", "SCHNEIDER.NS", "TATACOMM.NS",
        "TECHNOE.NS"
    ],
    # 29
    "Aviation": [
        "ADANIENT.NS", "GMRAIRPORT.NS", "INDIGO.NS"
    ],
    # 30
    "Logistics": [
        "ADANIPORTS.NS", "AEGISLOG.NS", "ALLCARGO.NS", "BLUEDART.NS", "CONCOR.NS", "DELHIVERY.NS",
        "GATEWAY.NS", "JSWINFRA.NS", "MAHLOG.NS", "SHADOWFAX.NS", "SNOWMAN.NS", "TCI.NS",
        "TCIEXP.NS", "TVSSCS.NS", "VRLLOG.NS"
    ],
    # 31
    "Hospitals": [
        "APOLLOHOSP.NS", "ASTERDM.NS", "FORTIS.NS", "KIMS.NS", "MAXHEALTH.NS", "MEDANTA.NS",
        "NH.NS", "RAINBOW.NS", "SHALBY.NS", "YATHARTH.NS"
    ],
    # 32
    "Pharma Formulations": [
        "ABBOTINDIA.NS", "AJANTPHARM.NS", "ALKEM.NS", "AUROPHARMA.NS", "CIPLA.NS", "DRREDDY.NS",
        "ERIS.NS", "GLAXO.NS", "GLENMARK.NS", "GRANULES.NS", "IPCALAB.NS", "LINCOLN.NS",
        "LUPIN.NS", "MANKIND.NS", "NATCOPHARM.NS", "PFIZER.NS", "SANOFI.NS", "SUNPHARMA.NS",
        "TORNTPHARM.NS", "WOCKPHARMA.NS", "ZYDUSLIFE.NS"
    ],
    # 33
    "Pharma CDMO & API": [
        "AARTIPHARM.NS", "BIOCON.NS", "CONCORDBIO.NS", "DIVISLAB.NS", "GLAND.NS", "JUBLPHARMA.NS",
        "LAURUSLABS.NS", "NEULANDLAB.NS", "PPLPHARMA.NS", "RUBICON.NS", "SAILIFE.NS", "SYNGENE.NS"
    ],
    # 34
    "Specialty Chemicals": [
        "AARTIIND.NS", "ATUL.NS", "DEEPAKNTR.NS", "DIAMINESQ.NS", "FINEORG.NS", "HSCL.NS",
        "NAVINFLUOR.NS", "PIDILITIND.NS", "PIIND.NS", "SRF.NS"
    ],
    # 35
    "Agrochemicals & Fertilisers": [
        "BAYERCROP.NS", "COROMANDEL.NS", "DEEPAKFERT.NS", "DHANUKA.NS", "GSFC.NS", "RALLIS.NS",
        "UPL.NS"
    ],
    # 36
    "Textiles": [
        "ABFRL.NS", "GOKEX.NS", "KPRMILL.NS", "LUXIND.NS", "PAGEIND.NS", "PGIL.NS",
        "TRIDENT.NS", "WELSPUNLIV.NS"
    ],
    # 37
    "Paints": [
        "ASIANPAINT.NS", "BERGEPAINT.NS", "INDIGOPNTS.NS", "KAMOPAINTS.NS", "KANSAINER.NS", "SHALPAINTS.NS",
        "SIRCA.NS"
    ],
    # 38
    "Jewellery & Gold": [
        "GOLDIAM.NS", "KALYANKJIL.NS", "PCJEWELLER.NS", "PNGJL.NS", "SENCO.NS", "SKYGOLD.NS",
        "THANGAMAYL.NS", "TITAN.NS"
    ],
    # 39
    "Silver": [
        "HINDZINC.NS", "VEDL.NS"
    ],
    # 40
    "Critical Minerals": [
        "ARE&M.NS", "HINDZINC.NS", "MOIL.NS", "NATIONALUM.NS", "NMDC.NS", "VEDL.NS"
    ],
    # 41
    "Metals & Mining": [
        "COALINDIA.NS", "HINDALCO.NS", "JINDALSTEL.NS", "JSL.NS", "JSWSTEEL.NS", "LLOYDSME.NS",
        "NMDC.NS", "SAIL.NS", "TATASTEEL.NS", "VAML.NS", "VEDL.NS", "VISL.NS"
    ],
    # 42
    "Telecom Services": [
        "BHARTIARTL.NS", "IDEA.NS", "NELCO.NS", "TATACOMM.NS", "TTML.NS"
    ],
    # 43
    "Telecom Infra": [
        "EXICOM.NS", "HFCL.NS", "INDUSTOWER.NS", "ITI.NS", "RAILTEL.NS", "STLTECH.NS",
        "TEJASNET.NS", "VINDHYATEL.NS"
    ],
    # 44
    "Media & Broadcasting": [
        "DBCORP.NS", "DEN.NS", "DISHTV.NS", "HATHWAY.NS", "NDTV.NS", "NETWORK18.NS",
        "PFOCUS.NS", "PVRINOX.NS", "SUNTV.NS", "ZEEL.NS"
    ],
    # 45
    "Music & Content": [
        "NAZARA.NS", "SAREGAMA.NS", "SHEMAROO.NS", "TIPSMUSIC.NS"
    ],
    # 46
    "Luxury": [
        "ETHOSLTD.NS", "LANDMARK.NS", "METROBRAND.NS", "PAGEIND.NS", "SULA.NS", "TITAN.NS",
        "TRENT.NS"
    ],
    # 47
    "QSR": [
        "DEVYANI.NS", "JUBLFOOD.NS", "RBA.NS", "SAPPHIRE.NS", "UFBL.NS", "WESTLIFE.NS"
    ],
    # 48
    "FMCG Staples": [
        "BRITANNIA.NS", "CCL.NS", "COFFEEDAY.NS", "COLPAL.NS", "DABUR.NS", "GODREJCP.NS",
        "HINDUNILVR.NS", "ITC.NS", "MARICO.NS", "NESTLEIND.NS", "PATANJALI.NS", "TATACONSUM.NS",
        "VBL.NS", "VINCOFE.NS"
    ],
    # 49
    "IT Services": [
        "COFORGE.NS", "HCLTECH.NS", "INFY.NS", "KPITTECH.NS", "LTM.NS", "MPHASIS.NS",
        "NEWGEN.NS", "OFSS.NS", "PERSISTENT.NS", "TCS.NS", "TECHM.NS", "WIPRO.NS",
        "ZENSARTECH.NS"
    ],
    # 50
    "Auto Passenger & CV": [
        "ASHOKLEY.NS", "EICHERMOT.NS", "HYUNDAI.NS", "M&M.NS", "MARUTI.NS", "TMCV.NS",
        "TMPV.NS"
    ],
    # 51
    "Two & Three Wheelers": [
        "BAJAJ-AUTO.NS", "EICHERMOT.NS", "HEROMOTOCO.NS", "OLAELEC.NS", "TVSMOTOR.NS"
    ],
    # 52
    "Auto Ancillary": [
        "ARE&M.NS", "BHARATFORG.NS", "BOSCHLTD.NS", "CIEINDIA.NS", "CRAFTSMAN.NS", "ENDURANCE.NS",
        "EXIDEIND.NS", "GABRIEL.NS", "LUMAXTECH.NS", "MINDACORP.NS", "MOTHERSON.NS", "MSUMI.NS",
        "SANSERA.NS", "SCHAEFFLER.NS", "SONACOMS.NS", "SUNDRMFAST.NS", "SUPRAJIT.NS", "TALBROAUTO.NS",
        "TIINDIA.NS", "UNOMINDA.NS", "ZFCVINDIA.NS"
    ],
    # 53
    "Tyres & Rubber Products": [
        "APOLLOTYRE.NS", "BALKRISIND.NS", "CEATLTD.NS", "GOODYEAR.NS", "JKTYRE.NS", "MODIRUBBER.NS",
        "MRF.NS", "TOLINS.NS", "TVSSRICHAK.NS", "VIAZ.NS"
    ],
    # 54
    "Sugar": [
        "AVADHSUGAR.NS", "BAJAJHIND.NS", "BALRAMCHIN.NS", "DALMIASUG.NS", "DBOL.NS", "DCMNVL.NS",
        "DHAMPURSUG.NS", "EIDPARRY.NS", "RENUKA.NS", "TRIVENI.NS", "UGARSUGAR.NS", "UTTAMSUGAR.NS"
    ],
    # 55
    "Paper": [
        "ANDHRAPAP.NS", "EMAMIPAP.NS", "JKPAPER.NS", "KUANTUM.NS", "ORIENTPPR.NS", "SESHAPAPER.NS",
        "STARPAPER.NS", "TNPL.NS", "WSTCSTPAPR.NS"
    ],
    # 56
    "Wires and Cables": [
        "APARINDS.NS", "BANSALWIRE.NS", "FINCABLES.NS", "KEI.NS", "POLYCAB.NS", "RRKABEL.NS",
        "UNIVCABLES.NS", "VGUARD.NS"
    ],
    # 57
    "Hotels & Hospitality": [
        "BYKE.NS", "CHALET.NS", "EIHOTEL.NS", "HLVLTD.NS", "INDHOTEL.NS", "ITCHOTELS.NS",
        "LEMONTREE.NS", "MHRIL.NS", "ORIENTHOT.NS", "TAJGVK.NS"
    ],
    # 58
    "PVC Pipes & Plumbing": [
        "APOLLOPIPE.NS", "ASTRAL.NS", "FINPIPE.NS", "JINDALPOLY.NS", "PRAKASH.NS", "PRINCEPIPE.NS",
        "SUPREMEIND.NS"
    ],
    # 59
    "Building Materials": [
        "AGI.NS", "APLAPOLLO.NS", "CARYSIL.NS", "CENTURYPLY.NS", "CERA.NS", "GREENPANEL.NS",
        "GREENPLY.NS", "KAJARIACER.NS", "RUSHIL.NS", "SOMANYCERA.NS"
    ],
    # 60
    "White Goods & Durables": [
        "BAJAJELEC.NS", "BLUESTARCO.NS", "BOROLTD.NS", "BPL.NS", "BUTTERFLY.NS", "CELLO.NS",
        "CROMPTON.NS", "EUREKAFORB.NS", "HAVELLS.NS", "HAWKINCOOK.NS", "IFBIND.NS", "LGEINDIA.NS",
        "ORIENTELEC.NS", "STOVEKRAFT.NS", "SYMPHONY.NS", "TTKPRESTIG.NS", "VGUARD.NS", "VOLTAS.NS",
        "WHIRLPOOL.NS"
    ],
    # 61
    "Footwear": [
        "BATAINDIA.NS", "CAMPUS.NS", "KHADIM.NS", "LIBERTSHOE.NS", "METROBRAND.NS", "MIRZAINT.NS",
        "RELAXO.NS"
    ],
    # 62
    "Diagnostics & Pathology": [
        "KRSNAA.NS", "LALPATHLAB.NS", "METROPOLIS.NS", "THYROCARE.NS", "VIJAYA.NS"
    ],
    # 63
    "Packaging Solutions": [
        "EPL.NS", "GARFIBRES.NS", "HINDCOMPOS.NS", "HUHTAMAKI.NS", "JINDALPOLY.NS", "MOLDTKPAC.NS",
        "POLYPLEX.NS", "TCPLPACK.NS", "UFLEX.NS"
    ],
    # 64
    "Shipbuilding": [
        "COCHINSHIP.NS", "GRSE.NS", "MAZDOCK.NS", "SCI.NS"
    ],
    # 65
    "Marine & Offshore Services": [
        "DREDGECORP.NS", "GESHIP.NS", "SEAMECLTD.NS", "SHREEJISPG.NS"
    ],
    # 66
    "Power Generation": [
        "ADANIPOWER.NS", "CESC.NS", "ENRIN.NS", "JPPOWER.NS", "JSWENERGY.NS", "NAVA.NS",
        "NHPC.NS", "NLCINDIA.NS", "NTPC.NS", "RPOWER.NS", "SJVN.NS", "TATAPOWER.NS",
        "TORNTPOWER.NS", "VEDPOWER.NS"
    ],
    # 67
    "Carbon and Graphite": [
        "GOACARBON.NS", "GRAPHITE.NS", "HEGAM.NS", "HSCL.NS", "PCBL.NS"
    ],
    # 68
    "Oil & Gas Midstream": [
        "ATGL.NS", "DEEPINDS.NS", "GAIL.NS", "IGL.NS", "MGL.NS", "PETRONET.NS"
    ],
    # 69
    "Travel & Tourism": [
        "BLS.NS", "IMAGICAA.NS", "IRCTC.NS", "IXIGO.NS", "TBOTEK.NS", "THOMASCOOK.NS",
        "WONDERLA.NS", "YATRA.NS"
    ],
    # 70
    "Business Services": [
        "CMSINFO.NS", "QUESS.NS", "SIS.NS", "TEAMLEASE.NS"
    ],
    # 71
    "Technology Hardware Distribution": [
        "DLINKINDIA.NS", "OPTIEMUS.NS", "REDINGTON.NS", "RPTECH.NS"
    ],
    # 72
    "IT Hardware & Peripherals": [
        "CONTROLPR.NS", "DCI.NS", "EBGNG.NS", "ESCONET.NS", "PANACHE.NS", "SMARTLINK.NS",
        "TVSELECT.NS"
    ],
    # 73
    "Water & Irrigation Infrastructure": [
        "IONEXCHANG.NS", "JISLJALEQS.NS", "KIRLOSBROS.NS", "KSB.NS", "ROTO.NS", "SHAKTIPUMP.NS",
        "WABAG.NS", "WELCORP.NS", "WPIL.NS"
    ],
    # 74
    "Real Estate & Realty": [
        "ABREL.NS", "ANANTRAJ.NS", "BRIGADE.NS", "DLF.NS", "GODREJPROP.NS", "LODHA.NS",
        "OBEROIRLTY.NS", "PHOENIXLTD.NS", "PRESTIGE.NS", "SIGNATURE.NS", "SOBHA.NS"
    ]
}
