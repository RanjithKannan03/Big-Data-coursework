package bigdata.transformations.pairing;

import org.apache.spark.api.java.function.PairFunction;
import scala.Tuple2;
import java.util.*;
import java.time.Instant;
import bigdata.objects.AssetFeatures;
import bigdata.objects.StockPrice;
import bigdata.technicalindicators.Returns;
import bigdata.technicalindicators.Volitility;
import bigdata.util.TimeUtil;
import bigdata.util.StockPriceDateComparator;

/**
 * Transforms grouped stock price data into ticker, AssetFeatures.
 */

public class AssetFeatureExtractor implements PairFunction<Tuple2<String, Iterable<StockPrice>>, String, AssetFeatures> {
	
	private static final long serialVersionUID = 7432376475825807491L;
	private final String datasetEndDate;

    public AssetFeatureExtractor(String datasetEndDate) {
        this.datasetEndDate = datasetEndDate;
    }
    
    
    // Converts to a list and filters and sorts by date.
    private List<StockPrice> preparePriceList(Iterable<StockPrice> rawPrices) {
        List<StockPrice> prices = new ArrayList<>();
        Instant endDate = TimeUtil.fromDate(this.datasetEndDate);

        for (StockPrice sp : rawPrices) {
            Instant currentPriceDate = TimeUtil.fromDate(sp.getYear(), sp.getMonth(), sp.getDay());
            // Only include prices up to the specified end date
            if (!currentPriceDate.isAfter(endDate)) {
                prices.add(sp);
            }
        }

        // Sort by date ascending
        prices.sort(new StockPriceDateComparator());
        return prices;
    }

    private List<Double> extractClosePrices(List<StockPrice> prices) {
        List<Double> closes = new ArrayList<>();
        for (StockPrice sp : prices) {
            closes.add(sp.getClosePrice());
        }
        return closes;
    }

    private AssetFeatures computeFeatures(List<Double> closePrices) {
        // Compute 5-day returns
        double returns = Returns.calculate(5, closePrices);

        // Extract volatility
        int size = closePrices.size();
        List<Double> lastYearPrices = closePrices.subList(size - 251, size);
        double volatility = Volitility.calculate(lastYearPrices);

        AssetFeatures af = new AssetFeatures();
        af.setAssetReturn(returns);
        af.setAssetVolitility(volatility);
        return af;
    }

    
    @Override
    public Tuple2<String, AssetFeatures> call(Tuple2<String, Iterable<StockPrice>> input) throws Exception {
        String ticker = input._1;
        Iterable<StockPrice> rawPrices = input._2;

        // Process Data
        List<StockPrice> priceList = preparePriceList(rawPrices);

        if (priceList.size() < 251) {
            return new Tuple2<>(ticker, null);
        }

        // Extract Close Prices for calculation
        List<Double> closePrices = extractClosePrices(priceList);

        // Calculate Features
        AssetFeatures features = computeFeatures(closePrices);

        return new Tuple2<>(ticker, features);
    }

    
}
