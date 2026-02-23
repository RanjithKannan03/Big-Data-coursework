package bigdata.transformations.maps;

import bigdata.objects.Asset;
import bigdata.objects.AssetFeatures;
import bigdata.objects.AssetMetadata;
import org.apache.spark.api.java.function.Function;
import scala.Tuple2;

public class AssetMapper implements Function<Tuple2<String, Tuple2<AssetFeatures, AssetMetadata>>, Asset> {
	
	// transform the features and metadata into assets
	
	private static final long serialVersionUID = -1206637689880735907L;

	@Override
    public Asset call(Tuple2<String, Tuple2<AssetFeatures, AssetMetadata>> input) {
        String ticker = input._1;
        AssetFeatures features = input._2._1;
        AssetMetadata metadata = input._2._2;

        features.setPeRatio(metadata.getPriceEarningRatio());

        return new Asset(
                ticker,
                features,
                metadata.getName(),
                metadata.getIndustry(),
                metadata.getSector()
        );
    }

}
